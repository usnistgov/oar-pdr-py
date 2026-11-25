"""
a module of common functions for use by pubpdr subcommands
"""
from argparse import ArgumentParser

from nistoar.pdr.publish.client.pdp import PDPPublishingClient
from nistoar.pdr.publish import SIPNotFoundError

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


