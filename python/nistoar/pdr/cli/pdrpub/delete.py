"""
A pdrpub subcommand used for deleting an SIP currently registered with the publishing service.
"""
import logging, argparse, os, shutil, tempfile, re
from typing import Mapping
from logging import Logger
from pathlib import Path

from nistoar.base.config import ConfigurationException
from nistoar.pdr.utils.cli import CommandFailure, explain
from nistoar.pdr.utils.io import write_json, read_nerd
from nistoar.pdr.exceptions import IDNotFound, PDRServerError
from nistoar.pdr.cli.pdrpub import comm as pdrpub
from nistoar.pdr.preserve.bagit.builder import BagBuilder
from nistoar.base.config import NORMAL
from nistoar.pdr.publish import (SIPNotFoundError, UnauthorizedPublishingRequest, 
                                 PDRServiceException, SIPConflictError, SIPValidationFailure)

default_name = "delete"
help = "remove an open SIP from the server."
description = \
"""
This command tells the publishing service to delete an open SIP.  If the SIP has been published 
before (i.e. an update was in progress), this command will revert the SIP state to the point it 
was before the revision was started.  If the -p option is used, the locally cached version of the 
SIP will be removed as well.  
"""

def load_into(subparser: argparse.ArgumentParser, current_dests: list=None, as_cmd: str=None):
    """
    load this command into a CLI by defining the command's arguments and options.
    :param argparser.ArgumentParser subparser:  the argument parser instance to define this command's 
                                                interface into it 
    :param list current_dests:  a list of destination names for parameters that have already been 
                                defined
    :param str as_cmd:  the subcommand name assigned to the action provided by this module
    :rtype: None
    """
    p = subparser
    p.description = description
    p.cmd = as_cmd

    p.add_argument("sip", metavar="DIRorJSONFILE", type=str, nargs='?',
                   help="the path to the local representation of the SIP.  If the name ends "+
                        "with '.json', it refers a single NERDm JSON file with DIRorJSONFILE. "+
                        "Otherwise, it must refer to an SIP metadata bag directory.  "+
                        "If not provided, --sipid must be specified.")
    p.add_argument("-I", "--sipid", metavar="SIPID", type=str, dest="sipid",
                   help="the identifier that the publishing services knows the SIP by.  Provided "+
                        "this only if the locally cached SIP does not exist.")
    p.add_argument("-r", "--rm-local", action="store_true", dest="rm",
                   help="remove the locally cached SIP after deleting it on the server")

    return None

def execute(args, config: Mapping=None, log: Logger=None):
    """
    execute this command: delete the remote SIP
    """
    if not log:
        log = logging.getLogger(default_name)
    if not config:
        config = {}

    if isinstance(args, list):
        # cmd-line arguments not parsed yet
        p = argparse.ArgumentParser()
        load_command(p)
        args = p.parse_args(args)

    if args.sip:
        if os.path.exists(args.sip):
            if args.sipid:
                raise CommandFailure(args.cmd, "Don't provide both --sipid/-I and SIP", 1)
            nerd = pdrpub.load_local_nerdm(args.sip, args.cmd)
            args.sipid = nerd.get("pdr:sipid")
            if not args.sipid:
                raise CommandFailure(args.cmd, f"{args.sip}: it appears this SIP has not been "+
                                     "committed to the server, yet;\n  won't attempt to delete "+
                                     "(consider -I)")
        elif args.sipid:
            log.warning("%s: Local SIP does not exist; using SIP-ID: %s", args.sip, args.sipid)
        else:
            raise CommandFailure(args.cmd, f"{args.sip}: Local SIP not found", 1)
    elif not args.sipid:
        raise CommandFailure(args.cmd, f"You must specify an SIP either with -I or a local SIP path", 2)

    assert args.sipid
    log = log.getChild(args.sipid)

    cli = pdrpub.create_pdp_client(args, config)
    try:
        nerd = cli.delete(args.sipid)
    except SIPNotFoundError as ex:
        raise CommandFailure(args.cmd, f"{args.sipid}: SIP not found on server", 1)
    except UnauthorizedPublishingRequest as ex:
        raise CommandFailure(args.cmd, f"{args.sipid}: Not authorized to delete", 1)
    except PDRServiceException as ex:
        raise CommandFailure(args.cmd,
                             "Trouble accessing the publishing service: "+str(ex), 5) from ex
    except Exception as ex:
        raise CommandFailure(args.cmd, "Unexpected error while accessing the publishing service: "+
                             str(ex), 5) from ex

    if args.rm:
        try:
            if not args.sip:
                log.warning("Ignoring -r/--rm-local: no local SIP specified")
            elif os.path.isfile(args.sip):
                # Note: if this does not end in .json, loading the sipid should have failed
                if not args.sip.endswith(".json"):
                    raise CommandFailure(args.cmd, f"Something's not right with SIP file, {args.sip}: "+
                                         "does not end in .json!", 1)
                os.remove(args.sip)
            elif os.path.isdir(args.sip):
                # Note: if this is not really an SIP, loading the sipid should have failed
                if not os.path.isfile(os.path.join(args.sip, "metadata", "nerdm.json")):
                    raise CommandFailure(args.cmd, f"{args.sip}, does not look an SIP bag!", 1)
                shutil.rmtree(args.sip)
        except CommandFailure as ex:
            raise
        except IOError as ex:
            raise CommandFailure(args.cmd, f"{args.sip}: Failed to delete SIP: "+str(ex), 1)

