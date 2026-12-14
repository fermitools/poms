#!/usr/bin/env python
import sys
import os
import os.path
import socket
import atexit
from textwrap import dedent
import io
import urllib.parse
import argparse
import logging
import logging.config
from markupsafe import Markup

import cherrypy
from cherrypy.process import plugins

import toml
from toml_parser import TConfig

from sqlalchemy import create_engine, text, text
from sqlalchemy.orm import scoped_session, sessionmaker
import sqlalchemy.exc

import toml

from prometheus_client import make_wsgi_app

from poms.webservice.poms_model import Experimenter, ExperimentsExperimenters, Experiment, FilterOutArchived
from poms.webservice.get_user import get_user
from poms.webservice import poms_service
from poms.webservice import jobsub_fetcher
from poms.webservice import samweb_lite
from poms.webservice import DMRService
from poms.webservice import logging_conf
from poms.webservice import logit


class SAEnginePlugin(plugins.SimplePlugin):
    def __init__(self, bus, app):
        """
        The plugin is registered to the CherryPy engine and therefore
        is part of the bus (the engine *is* a bus) registery.

        We use this plugin to create the SA engine. At the same time,
        when the plugin starts we create the tables into the database
        using the mapped class of the global metadata.

        Finally we create a new 'bind' channel that the SA tool
        will use to map a session to the SA engine at request time.
        """
        plugins.SimplePlugin.__init__(self, bus)
        self.app = app
        self.sa_engine = None
        self.bus.subscribe("bind", self.bind)

    def destroy(self):
        cherrypy.engine.exit()
        print("destroy worker")

    def start(self):
        section = self.app.config["Databases"]
        db = section["db"]
        dbuser = section["dbuser"]
        dbhost = section["dbhost"]
        dbport = section["dbport"]
        db_path = "postgresql://%s:@%s:%s/%s" % (dbuser, dbhost, dbport, db)
        self.sa_engine = create_engine(
            db_path,
            echo=False,
            echo_pool=False,
            pool_size=40,  # 40 connections total in pool
            pool_recycle=600,  # recycle after 10 minutes
            pool_pre_ping=True,  # check connections before using
        )
        atexit.register(self.destroy)

    def stop(self):
        if self.sa_engine:
            self.sa_engine.dispose()
            self.sa_engine = None

    def bind(self, session):
        session.configure(bind=self.sa_engine)


class SATool(cherrypy.Tool):
    def __init__(self):
        """
        The SA tool is responsible for associating a SA session
        to the SA engine and attaching it to the current request.
        Since we are running in a multithreaded application,
        we use the scoped_session that will create a session
        on a per thread basis so that you don's worry about
        concurrency on the session object itself.

        This tools binds a session to the engine each time
        a requests starts and commits/rollbacks whenever
        the request terminates.
        """
        cherrypy.Tool.__init__(self, "on_start_resource", self.bind_session, priority=20)
        self.session = scoped_session(sessionmaker(autoflush=True, autocommit=False, query_cls=FilterOutArchived))
        self.jobsub_fetcher = jobsub_fetcher.jobsub_fetcher(
            cherrypy.config.get("Elasticsearch", "cert"), cherrypy.config.get("Elasticsearch", "key")
        )
        self.samweb_lite = samweb_lite.samweb_lite()
        logit.log(f"Setting DMR Service")
        self.dmr_service = DMRService.DMRService(cherrypy.config.get("Shrek", {})) # Data-Dispatcher/Metacat/Rucio
        logit.log(f"cherrypy.request.dmr_service exists: {self.dmr_service is not None}")

    def _setup(self):
        cherrypy.Tool._setup(self)
        cherrypy.request.hooks.attach("on_end_resource", self.release_session, priority=80)

    def bind_session(self):
        cherrypy.engine.publish("bind", self.session)
        cherrypy.request.db = self.session
        cherrypy.request.jobsub_fetcher = self.jobsub_fetcher
        cherrypy.request.samweb_lite = self.samweb_lite
        cherrypy.request.dmr_service = self.dmr_service
        logit.log(f"cherrypy.request.dmr_service exists: {self.dmr_service is not None}")
        try:
            # Disabiling pylint false positives
            self.session.execute(text("SET SESSION lock_timeout = '300s';"))  # pylint: disable=E1101
            self.session.execute(text("SET SESSION statement_timeout = '400s';"))  # pylint: disable=E1101
            self.session.commit()  # pylint: disable=E1101
        except sqlalchemy.exc.UnboundExecutionError:
            # restart database connection
            cherrypy.engine.stop()
            cherrypy.engine.start()
            cherrypy.engine.publish("bind", self.session)
            cherrypy.request.db = self.session
            self.session = scoped_session(sessionmaker(autoflush=True, autocommit=False, query_cls=FilterOutArchived))
            self.session.execute(text("SET SESSION lock_timeout = '300s';"))  # pylint: disable=E1101
            self.session.execute(text("SET SESSION statement_timeout = '400s';"))  # pylint: disable=E1101
            self.session.commit()  # pylint: disable=E1101
            
    def release_session(self):
        # flushing here deletes it too soon...
        # cherrypy.request.jobsub_fetcher.flush()
        cherrypy.request.samweb_lite.flush()
        cherrypy.request.dmr_service.flush()
        cherrypy.request.db.close()
        cherrypy.request.db = None
        cherrypy.request.jobsub_fetcher = None
        cherrypy.request.samweb_lite = None
        cherrypy.request.dmr_service = None
        logit.log("Releasing session")
        self.session.remove()


class SessionTool(cherrypy.Tool):
    # will be created for each request.

    def __init__(self):
        cherrypy.Tool.__init__(self, "before_request_body", self.establish_session, priority=90)

    # Here is how to add aditional hooks. Left as example

    def _setup(self):
        cherrypy.Tool._setup(self)
        cherrypy.request.hooks.attach("before_finalize", self.finalize_session, priority=10)

    def finalize_session(self):
        pass

    def establish_session(self):
        pass
    
class SessionExperiment:
    def __init__(self, exp):
        self.experiment = exp.experiment
        self.name = exp.name
        self.logbook = exp.logbook
        self.snow_url = exp.snow_url
        self.restricted = exp.restricted


def urlencode_filter(s):
    if isinstance(s, Markup):
        s = s.unescape()
    s = s.encode("utf8")
    s = urllib.parse.quote(s)
    return Markup(s)


class _KeepMissing(dict):
    """dict for %-formatting that leaves unknown %(name)s placeholders as-is"""

    def __missing__(self, key):
        return "%%(%s)s" % key


def keyword_format_filter(value, keywords=None, **extra):
    """
    Display-only version of the %(name)s substitution done at launch time.
    Fills in campaign keywords plus any extra values (e.g. version=...);
    names that are only known at launch time are left as literal %(name)s
    rather than raising KeyError and failing the whole page.
    Lists/tuples (e.g. param_overrides pairs) are formatted element-wise.
    """
    fmt = _KeepMissing(keywords or {})
    fmt.update(extra)

    def one(s):
        if not isinstance(s, str) or "%(" not in s:
            return s
        try:
            return s % fmt
        except (ValueError, TypeError):
            return s

    if isinstance(value, (list, tuple)):
        return type(value)(one(x) for x in value)
    return one(value)


def augment_params():
    e = cherrypy.request.db.query(Experimenter).filter(Experimenter.username == get_user()).first()
    roles = ["analysis", "production-shifter", "production", "superuser"]
    exps = {}
    e2e = None
    if e.root is True:
        e2e = cherrypy.request.db.query(Experiment)
        for row in e2e:
            exps[row.experiment] = roles
    else:
        e2e = (
            cherrypy.request.db.query(ExperimentsExperimenters)
            .filter(ExperimentsExperimenters.experimenter_id == e.experimenter_id)
            .filter(ExperimentsExperimenters.active.is_(True))
        )
        for row in e2e:
            position = 0
            if e.root is True:
                position = 3
            elif row.role == "superuser":
                position = 3
            elif row.role == "production":
                position = 2
            else:  # analysis
                position = 1
            exps[row.experiment] = roles[:position]

    pathv = cherrypy.request.path_info.split("/")
    if len(pathv) >= 4:
        session_experiment = pathv[2]
        session_role = pathv[3]
        samexp = session_experiment
    else:
        # pick saved experiment/role
        session_experiment = None
        session_role = None
        samexp = "web"

    root = cherrypy.request.app.root
    root.jinja_env.globals.update(
        dict(
            session_role=session_role,
            session_experiment=session_experiment,
            user_authorization=exps.keys(),
            allowed_roles=exps,
            is_root=e.root,
            experimenter_id=e.experimenter_id,
            last_name=e.last_name,
            first_name=e.first_name,
            username=e.username,
            version=root.version,
            hostname=socket.gethostname(),
            pomspath=root.path,
            docspath=root.docspath,
            poms_servicenow_url = root.poms_servicenow_url,
            sam_base = root.sam_base.replace("web",samexp).replace("samsamdev","samdev"),
            landscape_base = root.landscape_base,
            fifemon_base = root.fifemon_base,
            all_roles=roles,
            ExperimentsExperimenters=ExperimentsExperimenters,
        )
    )

    # logit.log("jinja_env.globals: {}".format(str(root.jinja_env.globals)))
    # # DEBUG
    root.jinja_env.filters["urlencode"] = urlencode_filter
    root.jinja_env.filters["keyword_format"] = keyword_format_filter


def pidfile():
    pidfile = cherrypy.config.get("log.pidfile", None)
    pid = os.getpid()
    cherrypy.log.error("PID: %s" % pid)
    if pidfile:
        fd = open(pidfile, "w")
        fd.write("%s" % pid)
        fd.close()
        cherrypy.log.error("Pid File: %s" % pidfile)


def parse_command_line():
    parser = argparse.ArgumentParser()
    parser.add_argument("-cs", "--config", help="Filepath for POMS config file.")
    parser.add_argument("-sc", "--shrek_config", help="Filepath for SHREK config file.")
    parser.add_argument("--use-wsgi", dest="use_wsgi", action="store_true", help="Run behind WSGI. (Default)")
    parser.add_argument("--no-wsgi", dest="use_wsgi", action="store_false", help="Run without WSGI.")
    parser.set_defaults(use_wsgi=True)
    args = parser.parse_args()
    return parser, args


# if __name__ == '__main__':
run_it = True
if run_it:

    poms_config_path = os.environ.get("WEB_CONFIG", "/home/poms/private/poms/config/prod.webservice.toml")
    shrek_config_path = os.environ.get("SHREK_CONFIG", "/home/poms/private/shrek/config/dev.shrek.toml")
    parser, args = parse_command_line()
    if args.config:
        poms_config_path = args.config
    if args.shrek_config:
        shrek_config_path = args.shrek_config

    #
    # make %(HOME) and %(POMS_DIR) work in various sections
    #
    confs = dedent(
        """
       [DEFAULT]
       HOME="%(HOME)s"
       POMS_DIR="%(POMS_DIR)s"
    """
        % os.environ
    )

    poms_cf = open(poms_config_path, "r")
    confs = confs + poms_cf.read()
    poms_cf.close()
    
    with open(shrek_config_path, 'r') as shrek_cf:
        shrek_config = toml.load(shrek_cf)
    
    
    try:
        cherrypy.config.update(io.StringIO(confs.replace("true", "True").replace("false", "False")))
        cherrypy.config.update({"Shrek":shrek_config})
        # cherrypy.config.update(poms_config_path)
    except IOError as mess:
        print(mess, file=sys.stderr)
        parser.print_help()
        raise SystemExit

    # add dowser in to monitor memory...
    # dapp = cherrypy.tree.mount(dowser.Root(), '/dowser')

    poms_instance = poms_service.PomsService()
    config = TConfig()
    cherrypy_config = config.get_cherrypy_config()
    
    app = cherrypy.tree.mount(poms_instance, poms_instance.path, cherrypy_config)
    cherrypy.tree.graft(make_wsgi_app(), poms_instance.path + "/metrics")

    SAEnginePlugin(cherrypy.engine, app).subscribe()
    cherrypy.tools.db = SATool()
    cherrypy.tools.psess = SessionTool()

    cherrypy.tools.augment_params = cherrypy.Tool("before_handler", augment_params, None, priority=30)

    cherrypy.engine.unsubscribe("graceful", cherrypy.log.reopen_files)

    logging.config.dictConfig(logging_conf.LOG_CONF)
    section = app.config["POMS"]
    log_level = section["log_level"]
    logit.setlevel(log_level)
    logit.log("POMSPATH: %s" % poms_instance.path)
    logit.log("poms_config_path: %s" % poms_config_path)
    logit.log("shrek_config_path: %s" % shrek_config_path)
    logit.log("cherrypy.config['Shrek']: %s" % repr(cherrypy.config["Shrek"]))
    pidfile()

    poms_instance.post_initialize()
    

    if args.use_wsgi:
        cherrypy.server.unsubscribe()

    cherrypy.engine.start()
    
    if not args.use_wsgi:
        cherrypy.engine.block()  # Disable built-in HTTP server when behind wsgi
        logit.log("Starting Cherrypy HTTP")
        
    
    application = cherrypy.tree

    # END
