"""
pdrpub command-line program for publishing DAPs as a client to the PDR Programmatic Data Publishing
(PDP) web service.
"""
import logging, os, sys
from copy import deepcopy
import traceback as tb
from collections.abc import Mapping
from argparse import ArgumentParser
import importlib.resources

from nistoar.pdr.exceptions import *
from nistoar.pdr.publish import cmd as pub
from nistoar.base import config as cfgmod
from nistoar.base.config import ConfigurationException
from nistoar.pdr.utils import cli
from nistoar.pdr import def_etc_dir
from . import initupd, validate, refresh, update, finalize, publish, delete, status
# from nistoar.pdr.publish.cmd import prepupd

description = \
"""run a publishing operation via the PDP service.

The subcommands allow one to use the PDP service to publish a dataset through the Programmatic 
Data Publishing web service.  One of its main uses is for makding updates to datasets that have 
been published before.  In this use case, the user can pull down a representation of the dataset 
to local storage, edit the metadata, and then resubmit the changes back to the interface.  
"""
epilog = None
default_prog_name = "pdrpub"
default_conf_file = os.path.join(def_etc_dir, "pdrpub_conf.yml")

class PDRPubSuite(cli.CLISuite):
    """
    a :py:class:`~nistoar.pdr.utils.cli.CLISuite` specialized for the pdrpub command.
    """
    def load_config(self, args):
        if not args.conf and not args.livesys:
            # try loading a config file from a resource
            conffile = self.suitename
            if args.conftag:
                conffile += f"-{args.conftag}"
            conffile += ".json"
#            with importlib.resources.path(sys.modules[__package__], "config", conffile) as cfgpath:  # req py 3.13
            with importlib.resources.path(sys.modules[__package__], conffile) as cfgpath:
                if cfgpath.is_file():
                    return cfgmod.load_from_file(cfgpath)
            if args.conftag:
               raise cli.CommandFailure(args.cmd, "Unable to find built-in configuration with tag="+
                                        args.conftag, 2)
        return super().load_config(args)


def main(cmdname, args):
    """
    a function that executes the ``pdrpub`` command-line tool.  
    """
    if not cmdname:
        cmdname = default_prog_name

    argparser = define_prog_opts(cmdname, description, epilog)
    pdrpub = PDRPubSuite(cmdname, default_conf_file, argparser)

    pdrpub.load_subcommand(initupd)
    pdrpub.load_subcommand(status)
    pdrpub.load_subcommand(validate)
    pdrpub.load_subcommand(refresh)
    pdrpub.load_subcommand(update)
    pdrpub.load_subcommand(finalize)
    pdrpub.load_subcommand(publish)
    pdrpub.load_subcommand(delete)

    pdrpub.execute(args)
    return args

def define_prog_opts(progname: str, description: str=None, epilog: str=None, parser: ArgumentParser=None):
    """
    define the top level arguments for the midasadm script

    :param str progname:    the name show as the name of the top-level program
    :param str description: the summary of the command that precedes the argument descriptions (optional)
    :param str epilog:      description to appear after the argument descriptions (optional)
    :param ArgumentParser parser:  a pre-instantiated parser to configure and resturn; if not provided,
                            one will be created fresh and returned configured.
    """
    parser = cli.define_prog_opts(progname, description, epilog, parser)

    parser.add_argument("-p", "--config-tag", metavar='NAME', type=str, dest="conftag",
                        help="load an internal configuration identified by a platform tag "
                             "NAME.  This is typically a value like 'local', 'test', 'train' "
                             "etc.  If a corresponding configuration is not defined, the "
                             "command exits with an error.  This option is ignored if --config "
                             "or --in-live-system is set.")
    parser.add_argument("-P", "--publish-svc-url", metavar='URL', type=str, dest="pdpurl",
                        help="the base URL for the PDP service to use.  It should include the API "
                             "convention (e.g. pdp0, pdp1) unless -C is also used.")
    parser.add_argument("-C", "--convention", "--conv", metavar="NAME", type=str, dest="conv",
                        help="a label identifying the PDP API convention to use (where thhe default "
                             "is controlled by the configuration)")
    parser.add_argument("-x", "--cert-name", metavar="NAME", type=str, dest="xname",
                        help="a basename for the X.509 client certificate to use as identtity "+
                             "credentials.  This command will look for files named NAME.key and "+
                             "NAME.crt in the directory given by the OAR_CRED_DIR environment variable "+
                             "(which defaults to $HOME/.ssh).  Ignored if -X is used.")
    parser.add_argument("-X", "--cert-paths", metavar="FILE,FILE", type=str, dest="xpath",
                        help="a comma-separated pair of file paths giving the locations of the X.509 "+
                             "certificate and key files, respectively, to use as identity credentials")

    return parser


