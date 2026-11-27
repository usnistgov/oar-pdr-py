"""
A pdrpub subcommand used for initializing an update to a DAP SIP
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
from nistoar.pdr.publish import SIPNotFoundError, UnauthorizedPublishingRequest, PDRServiceException

default_name = "refresh"
help = "update the NERDm metadat in the local SIP with the version currently at the publishing service"
description = \
"""
This command will replace the NERDm metadata in the local cache of an SIP with the metadata currently 
cached in the publishing service.  If there is not yet a local cahce of the SIP, you should use the 
initupd command to establish it.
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
                        "Otherwise, it must refer to an SIP metadat bag directory.")
    p.add_argument("sipid", metavar="SIPID", type=str, nargs='?',
                   help="the identifier that the publishing services knows the SIP by.  This is only "+
                        "required if DIRorJSONFILE refers to a JSON file that does not exist yet.  "+
                        "If not provided, the SIPID will be extracted from the local cache of the SIP "+
                        "(refered to by DIRorJSONFILE)")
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
        if args.sip.endswith(".json") and args.sipid:
            log.warning("%s does not exist yet; will attempt to create it from the service", args.sip)
        else:
            raise CommandFailure(args.cmd,
                                 f"Local SIP not does not exist, yet (use initupd to create it)", 1)

    if not args.sipid:
        nerd = pdrpub.load_local_nerdm(args.sip, args.cmd)
        args.sipid = nerd.get("pdr:sipid")
        if not args.sipid:
            args.sipid = pdrpub.determine_sipid(nerd.get("pdr:aipid"))
    if not args.sipid:
        raise CommandFailure(args.cmd, "Unable to determine SIP ID; provide on commmand-line", 2)
    log = log.getChild(args.sipid)

    cli = pdrpub.create_pdp_client(args, config)
    try:
        nerd = cli.get_sip(args.sipid)
    except SIPNotFoundError as ex:
        raise CommandFailure(args.cmd, "{args.sipid}: SIP not found on server", 1)
    except UnauthorizedPublishingRequest as ex:
        raise CommandFailure(args.cmd, "{args.sipid}: Not authorized (though authenticated)", 1)
    except PDRServiceException as ex:
        raise CommandFailure(args.cmd,
                             "Trouble accessing the publishing service: "+str(ex), 5) from ex
    except Exception as ex:
        raise CommandFailure(args.cmd, "Unexpected error while accessing the publishing service: "+
                             str(ex), 5) from ex

    if args.sip.endswith(".json"):
        log.info("Refreshing local SIP record, %s", args.sip)
        try:
            write_json(nerd, args.sip)
        except Exception as ex:
            raise CommandFailure(args.cmd,
                                 f"Failed to write metadata to {args.sip}: {str(ex)}", 1) from ex

    else:
        # writing NERDm to an SIP bag
        log.info("Refreshing local SIP bag, %s", args.sip)
        try:
            update_local_bag(nerd, args.sip, log)
        except CommandFailure as ex:
            raise
        except Exception as ex:
            log.exception("Unexpected failure: %s", str(ex))
            log.warning("Unexpected failure may have left local SIP in partially updated state")
            raise 

def update_local_bag(nerd: Mapping, bagdir: str, log: Logger):
    bagb = BagBuilder.forBag(bagdir)
    assert os.path.isdir(bagb.bagdir)

    # create a look up for file components in the nerdm record
    filecomps = {}
    nonfiles = []
    for comp in nerd.get('components', []):
        if 'filepath' in comp:
            filecomps[comp['filepath']] = comp
        else:
            nonfiles.append(comp)

    # set resource level metadata
    if nonfiles:
        nerd['components'] = nonfiles
    elif 'components' in nerd:
        del nerd['components']
    bagb.replace_metadata_for('', nerd)

    # now iterate through the file components in the bag to determine if it
    # should get updated or removed
    delcolls = []     # collections to delete
    for fp in bagb.bag.iter_data_components():
        if fp in filecomps:
            what = "folder" if nrdutil.is_type(filecomps[fp], "Subcollection") else "file"
            log.log(NORMAL, "Refreshing %s metadata for %s", what, fp)
            bagb.replace_metadata_for(fp, filecomps[fp])
        else:
            # to be deleted
            oldnerd = bagb.bag.nerd_metadata_for(self, fp)
            if nrdutil.is_type(oldnerd, "Subcollection"):
                # wait to delete a collection in case it's not empty
                if not oldnerd.get('filepath'):
                    oldnerd['filepath'] = fp
                delcolls.append(fp)
            else:
                # it's a file; delete it
                log.info("Removing file, %s", fp)
                bagb.remove_component(fp)

    for comp in delcolls:
        try:
            fp = next(bagb.bag.iter_data_components(comp['filepath']))
        except StopIteration:
            # there's nothing under this collection
            log.info("Removing empty folder, %s", comp['filepath'])
            bagb.remove_component(fp)
        else:
            # it's not empty!
            log.warning("Server SIP is missing non-empty Subcollection component; not removing locally")

        
    
                
        

        
