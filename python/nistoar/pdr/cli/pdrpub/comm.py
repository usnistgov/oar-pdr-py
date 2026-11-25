"""
a module of common functions for use by pubpdr subcommands
"""
import os, re
from argparse import ArgumentParser

from nistoar.pdr.publish.client.pdp import PDPPublishingClient
from nistoar.pdr.utils.cli import CommandFailure
from nistoar.pdr.utils.io import read_json, NERDError
from nistoar.pdr.publish import SIPNotFoundError
from nistoar.pdr.preserve.bagit.bag import NISTBag

def create_pdp_client(args, config):
    pubcfg = config["publish_service"] if "publish_service" in config else config

    pdpurl = args.pdpurl
    if not pdpurl:
        pdpurl = pubcfg.get("service_endpoint")
        if not args.conv:
            args.conv = pubcfg.get("convention")
    if args.conv:
        pdpurl = '/'.join([pdpurl.rstrip('/'), args.conv])

    return PDPPublishingClient(pubcfg, pdpurl)

def sip_is_open(sipid, pdpclient):
    """
    return True if the specified SIP has already been opened on the publishing server.  

    This should be used to detect if the SIP is already in the publication process (either 
    by the caller or someone else).  

    :param str sipid:  the SIP identifier
    :param PDPPublishingClient pdpclient:  the client to use to contact the publishing service
    """
    return pdpclient.sip_is_open(sipid)


def load_local_nerdm(sippath, cmdname):
    """
    return the full NERDm metadata from the given local cache of an SIP.

    :param str sippath:  the path either to a local JSON file (ending with the ".json" extension)
                         or to an SIP bag directory.
    :param str cmdname:  the name of the command that this function is being called for.  This is 
                         used when raising a CommandFailure if something goes wrong
    """
    nerd = None
    if sippath.endswith(".json"):
        if not os.path.isfile(sippath):
            raise CommandFailure(cmdname, f"{sippath}: not a file", 3)
        try:
            nerd = read_json(sippath)
        except ValueError as ex:
            raise CommandFailure(cmdname, f"{sippath}: JSON syntax error: {str(ex)}", 1) from ex
        except Exception as ex:
            raise CommandFailure(cmdname, f"{sippath}: failed to read: {str(ex)}", 3) from ex

    else:
        if not os.path.isdir(sippath):
            raise CommandFailure(cmdname, f"{sippath}: not an SIP bag: not a directory", 3)
        bag = NISTBag(sippath)
        if not os.path.isfile(bag.nerd_file_for('')):
            raise CommandFailure(cmdname, f"{sippath}: does not look like an SIP bag: " +
                                 "missing metadata/nerdm.json", 3)
        try:
            nerd = bag.nerdm_record(True)
        except Exception as ex:
            if isinstance(ex, NERDError) and isinstance(ex.cause, ValueError):
                raise CommandFailure(cmdname, f"{sippath}: JSON syntax error: {str(ex.cause)}", 1)
            raise CommandFailure(cmdname, f"{sippath}: Trouble extracting NERDm metadata: "+
                                 str(ex), 3)

    if not nerd:
        raise CommandFailure(cmdname, "{sippath}: no or empty NERDm metadata found", 1)
    return nerd

def determine_sipid(aipid):
    """
    construct an appropriate SIP identifier for the given AIP ID.  

    If an appropriately transformed ID can not be formed, the original AIP ID will be returned
    """
    if not aipid:
        return None
    m = re.search(r'^[0-9A-F]{32}(\d{3,4})$', aipid)
    if m:
        # this is an old-style UUID-based AIP ID
        recno = m.group(1)
        if len(recno) < 4:
            recno = "0"+recno
        return "mds2:"+recno

    if '-' in aipid:
        # PDR ID-derived AIP ID
        return re.sub(r'\-', ':', aipid, 1)

    return aipid

