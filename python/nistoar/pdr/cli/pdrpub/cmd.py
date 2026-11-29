"""
pdrpub command-line program for publishing DAPs as a client to the PDR Programmatic Data Publishing
(PDP) web service.
"""
import logging, os, sys
from copy import deepcopy
import traceback as tb
from collections.abc import Mapping
from argparse import ArgumentParser

from nistoar.pdr.exceptions import *
from nistoar.pdr.publish import cmd as pub
from nistoar.base import config as cfgmod
from nistoar.base.config import ConfigurationException
from nistoar.pdr.utils import cli
from nistoar.pdr import def_etc_dir
from . import initupd, validate, refresh, update, finalize, publish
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
    pass

def main(cmdname, args):
    """
    a function that executes the ``pdrpub`` command-line tool.  
    """
    if not cmdname:
        cmdname = default_prog_name

    argparser = define_prog_opts(cmdname, description, epilog)
    pdrpub = PDRPubSuite(cmdname, default_conf_file, argparser)

    pdrpub.load_subcommand(initupd)
    pdrpub.load_subcommand(validate)
    pdrpub.load_subcommand(refresh)
    pdrpub.load_subcommand(update)
    pdrpub.load_subcommand(finalize)
    pdrpub.load_subcommand(publish)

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
    
    parser.add_argument("-P", "--publish-svc-url", metavar='URL', type=str, dest="pdpurl",
                        help="the base URL for the PDP service to use.  It should include the API "
                             "convention (e.g. pdp0, pdp1) unless -C is also used.")
    parser.add_argument("-C", "--convention", "--conv", metavar="NAME", type=str, dest="conv",
                        help="a label identifying the PDP API convention to use (where thhe default "
                             "is controlled by the configuration)")

    return parser


