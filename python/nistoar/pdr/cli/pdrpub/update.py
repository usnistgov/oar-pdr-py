"""
A pdrpub subcommand used for submitting SIP metadata to the publishing service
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
                                 PDRServiceException, SIPConflictError)

default_name = "update"
help = "send local SIP metadata to the server"
description = \
"""
Use this command to submit an SIP or partial SIP to the publishing service.  Either a full NERDm 
record, complete with components, can be sent, or just an imcomplete record.  In either case, this 
this command can be used multiple times to update the SIP on the server until it is ready to 
publish.  After all metadata updates have be sent and the SIP is complete, you can use the 'publish'
command to commit the SIP, triggering preservation and putblication.  Alternatively, on the final 
submission (or if a complete record is submitted), you can use the -p option to publish.

Currently, pubpdr does not support SIPs incluidng data files.  Only new publications without data 
files or updates to previously published datasets (see 'initupd' command) are supported.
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

    p.add_argument("sip", metavar="DIRorJSONFILE", type=str, 
                   help="the path to the local representation of the SIP.  If the name ends with '.json', "+
                        "it refers a single NERDm JSON file with DIRorJSONFILE. "+
                        "Otherwise, it must refer to an SIP metadata bag directory.")
    p.add_argument("-f", "--finalize", action='store_true', dest='finalize',
                   help="Assume that the metadata being submitted establishes a complete SIP and that "+
                        "no more updates will be made, and apply any additional updates necessary for "+
                        "publication.  This is equivalent to the finalize command.")
    p.add_argument("-p", "--publish", action='store_true', dest='publish',
                   help="Assume that the metadata being submitted establishes a complete SIP and that "+
                        "no more updates will be made, and commit the SIP for preservation and publication")

    return None

def execute(args, config: Mapping=None, log: Logger=None):
    """
    execute this command: create the updatable SIP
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

    if not os.path.exists(args.sip):
        raise CommandFailure(args.cmd,
                             f"Local SIP not does not exist, yet (use initupd to create it)", 1)

    nerd = pdrpub.load_local_nerdm(args.sip, args.cmd)
    sipid = nerd.get("pdr:sipid")
    if not sipid:
        sipid = pdrpub.determine_sipid(nerd.get("pdr:aipid"))
    if not sipid and ':' in nerd.get('@id', ''):
        sipid = nerd['@id']
    log = log.getChild(sipid)

    cli = pdrpub.create_pdp_client(args, config)
    try:
        nerd = cli.update_sip(nerd)
        log.info("Successfully updated SIP metadata")
        if args.finalize:
            if not nerd.get("pdr:sipid"):
                raise RuntimeError("pdr:sipid not set in SIP")
            nerd = cli.finalize(nerd["pdr:sipid"])
        if args.publish:
            if not nerd.get("pdr:sipid"):
                raise RuntimeError("pdr:sipid not set in SIP")
            nerd = cli.submit(nerd["pdr:sipid"])
    except SIPValidationFailure as ex:
        log.error(ex.explain())
        raise CommandFailure(args.cmd,
                             f"{args.sipid}: SIP errors must be fixed before it can be published", 1)
    except SIPConflictError as ex:
        raise CommandFailure(args.cmd, f"{sipid}: SIP cannot be updated at this time: "+str(ex), 1)
    except UnauthorizedPublishingRequest as ex:
        raise CommandFailure(args.cmd, f"{sipid}: Not authorized (though authenticated)", 1)
    except PDRServiceException as ex:
        raise CommandFailure(args.cmd,
                             "Trouble accessing the publishing service: "+str(ex), 5) from ex
    except Exception as ex:
        raise CommandFailure(args.cmd, "Unexpected error while accessing the publishing service: "+
                             str(ex), 5) from ex

    pdrpub.update_local_sip(nerd, args.sip, log)

