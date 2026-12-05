"""
a module of common functions for use by pubpdr subcommands
"""
import os, re
from argparse import ArgumentParser
from typing import Mapping
from logging import Logger
from copy import deepcopy

from nistoar.pdr.publish.client.pdp import PDPPublishingClient
from nistoar.pdr.utils.cli import CommandFailure
from nistoar.pdr.utils.io import read_json, write_json, NERDError
from nistoar.pdr.publish import SIPNotFoundError
from nistoar.pdr.preserve.bagit.bag import NISTBag
from nistoar.pdr.preserve.bagit.builder import BagBuilder

def create_pdp_client(args, config):
    pubcfg = config["publish_service"] if "publish_service" in config else config

    pdpurl = args.pdpurl
    if not pdpurl:
        pdpurl = pubcfg.get("service_endpoint")
        if not args.conv:
            args.conv = pubcfg.get("convention")
    if args.conv:
        pdpurl = '/'.join([pdpurl.rstrip('/'), args.conv])

    creds = get_credentials(args)
    if creds:
        pubcfg.setdefault('auth', {})
        pubcfg['auth']['client_cert'] = creds[0]
        pubcfg['auth']['client_key'] = creds[1]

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

def update_local_sip(nerd: Mapping, sippath: str, log: Logger):
    """
    Use the given NERDm Resrouce record update a local SIP.  

    If the specified SIP path can point either to a JSON file (which must include the ".json" 
    extension) or to a bag's root directory.

    :param str    nerd:  the NERDm Resource Record
    :param str sippath:  the path to the local SIP to update
    :param Logger  log:  a logger to send messages to about what is getting updated.  
    """
    nerd = deepcopy(nerd)
    rmkeys = [k for k in nerd.keys() if k.startswith("pdr:") and k not in ["pdr:sipid", "pdr:aipid"]]
    for k in rmkeys:
        del nerd[k]
    
    if sippath.endswith(".json"):
        log.info("Refreshing local SIP record, %s", sippath)
        try:
            write_json(nerd, sippath)
        except Exception as ex:
            raise CommandFailure(args.cmd,
                                 f"Failed to write metadata to {args.sip}: {str(ex)}", 1) from ex

    else:
        # writing NERDm to an SIP bag
        log.info("Refreshing local SIP bag, %s", sippath)
        try:
            update_local_bag(nerd, sippath, log)
        except CommandFailure as ex:
            raise
        except Exception as ex:
            log.exception("Unexpected failure: %s", str(ex))
            log.warning("Unexpected failure may have left local SIP in partially updated state")
            raise 

def update_local_bag(nerd: Mapping, bagdir: str, log: Logger):
    """
    Use the given NERDm Resrouce record update a local SIP bag

    :param str   nerd:  the NERDm Resource Record
    :param str bagdir:  the path to the local SIP bag to update
    :param Logger log:  a logger to send messages to about what is getting updated.  
    """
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


def get_credentials(args):
    """
    return a 2-tuple containing the paths to X.509 certificate and key files to provide as 
    credentials to the publishing service.
    """
    out = None
    if args.xpath:
        out = args.xpath.split(',', 1)
        if len(out) < 2 or not out[1]:
            raise CommandFailure(args.cmd, "--cert-paths: not a comma-separated pair of file paths", 2)

    elif args.xname:
        certdir = os.environ.get('OAR_CRED_DIR')
        if not certdir:
            certdir = os.environ.get('HOME')
            if not certdir:
                raise ComandFailure(args.cmd, "Unable to find credentials: HOME env var not set", 1)
            certdir = os.path.join(certdir, ".ssh")
        if not os.path.isdir(certdir):
            raise ComandFailure(args.cmd,
                                "Unable to find credentials: cert dir does not exist as a directory: "+
                                certdir, 2)
        out = (os.path.join(certdir, args.xname+".crt"), os.path.join(certdir, args.xname+".key"))

    if out:
        if not os.path.isfile(out[0]):
            raise CommandFailure(args.cmd, out[0]+": cert does not exist as a file", 2)
        if not os.path.isfile(out[1]):
            raise CommandFailure(args.cmd, out[1]+": key does not exist as a file", 2)
        return tuple(out)

    return None
