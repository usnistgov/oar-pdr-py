"""
A pdrpub subcommand that displays the current status of an SIP
"""
import logging, argparse, sys, os, shutil, io, pprint, json
from typing import Mapping
from logging import Logger
from pathlib import Path

from nistoar.base.config import ConfigurationException
from nistoar.pdr.utils.cli import CommandFailure, SilentExit, explain
from nistoar.pdr.utils.io import write_json, read_nerd
from nistoar.pdr.exceptions import IDNotFound, PDRServerError
from nistoar.pdr.cli.pdrpub import comm as pdrpub
from nistoar.pdr.publish.service import status
from nistoar.pdr.preserve.bagit.builder import BagBuilder
from nistoar.base.config import NORMAL
from nistoar.pdr.publish import (SIPNotFoundError, UnauthorizedPublishingRequest, 
                                 PDRServiceException, SIPConflictError, SIPValidationFailure)

default_name = "status"
help = "display the status of an SIP"
description = \
"""
This command displays the status of an SIP registered with the publishing service.  A human-readable 
version is displayed to standard out unless the output is suppressed with the -q, -s, --state, or
--json option.  A key piece of the status information is the SIP's state, which can have one of these
values: not found, pending (ready for updates or publishing), awaiting (requires an update before 
publishing), processing (busy--cannot be currently updated), finalized (ready for publishing), 
submitted (publishing underway and cannot be edited), published, failed, and on-hold.  The --state 
will print the state value to standard output instead of the full status summary.  When the output is 
suppressed with -q/--quiet, the output will be recorded to the log; the -s/--silent option suppresses
the output without writing the summary to the log.  

The exit code will reflect the current state of the SIP:  a zero exit code indicates that 
the SIP is open and ready for further operations (i.e. pending, awaiting, or finalized); 11 indicates 
that the SIP is not yet known to the publishing service (not found); 12 indicates it is busy (i.e. 
processing or submitted); 13 indicates that the SIP failed to publish due to a problem that 
must be corrected by the client; 20 indicates that it has been published successfully, and 21 indicates 
the SIP's publishing process has been paused due to an issue requiring administrative attention.  
(Normally, this state results in an administrator being alerted automatically.)  Positive exit states 
less than 10 indicate a usage, server, or communication error.

Note that the local SIP will remain unchanged by use of this command.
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
    p.add_argument("-s", "--silent", action="store_true", dest="silent",
                   help="suppress all output to terminal and do not write summary to log")
    p.add_argument("-j", "--json", action="store_true", dest="json",
                   help="write summary in JSON format to standard output.  This acts like -s if "+
                        "combined with -q")
    p.add_argument("--state", action="store_true", dest="stateonly",
                   help="Instead of writing out the full summary, display only the SIP state value.")
    p.add_argument("--show-diffs", action="store_true", dest="diffs",
                   help="display the differences between the local SIP metadata and the metadata on the "+
                        "server.")
    p.add_argument("-o", "--output", metavar='FILE', dest="outfile",
                   help="write summary into FILE instead of standard out")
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

    nerd = None
    if args.sip:
        if os.path.exists(args.sip):
            if args.sipid:
                raise CommandFailure(args.cmd, "Don't provide both --sipid/-I and SIP", 1)
            nerd = pdrpub.load_local_nerdm(args.sip, args.cmd)
            if not args.sipid:
                args.sipid = nerd.get("pdr:sipid") or nerd.get("@id")
            if not args.sipid:
                raise CommandFailure(args.cmd,
                                     f"{args.sip}: Unable to extract SIP ID; use -I to specify", 2)
        elif args.sipid:
            log.warning("%s: Local SIP does not exist; using SIP-ID: %s", args.sip, args.sipid)
        else:
            raise CommandFailure(args.cmd, f"{args.sip}: Local SIP not found", 1)
    elif not args.sipid:
        raise CommandFailure(args.cmd, f"You must specify an SIP either with -I or a local SIP path", 2)
    elif args.diffs:
        raise CommandFailure(args.cmd, f"Unable to support --show-diffs: local SIP not provided", 2)

    assert args.sipid
    log = log.getChild(args.sipid)

    cli = pdrpub.create_pdp_client(args, config)
    try:
        nerd = cli.get_sip(args.sipid)
    except SIPNotFoundError as ex:
        summarize_notfound(args, config, log)
        raise CommandFailure(args.cmd, f"SIP not found on server", 11) from ex
    except UnauthorizedPublishingRequest as ex:
        raise CommandFailure(args.cmd, f"{args.sipid}: Not authorized (though authenticated)", 1) from ex
    except PDRServiceException as ex:
        raise CommandFailure(args.cmd,
                             "Trouble accessing the publishing service: "+str(ex), 5) from ex
    except Exception as ex:
        raise CommandFailure(args.cmd, "Unexpected error while accessing the publishing service: "+
                             str(ex), 5) from ex

    stat = nerd.get("pdr:status")
    if not stat:
        raise CommandFailure(args.cmd, f"{args.sipid}: Response does not contain status information!", 1)

    if args.diffs:
        if nerd.get('pdr:status'):
            del nerd['pdr:status']
        if nerd.get('pdr:pub_status'):
            del nerd['pdr:pub_status']
        if nerd.get('pdr:state'):
            del nerd['pdr:state']
        stat['diffs'] = calc_diffs(nerd, args.sip, log)

    if not args.silent:
        summarize(stat, args, config, log)
    exit_with_state(nerd.get("pdr:status", {}).get("state"))

def calc_diffs(remote_nerd, local_sip, log):
    try:
        import deepdiff
    except ImportError as ex:
        log.warning("Unable to support --show-diffs: deepdiff module not installed")
        return None

    local_nerd = None
    try:
        if not os.path.exists(local_sip):
            raise ValueError(f"calc_diffs(): {local_sip}: local_sip not found")
        elif os.path.isdir(local_sip):
            bag = NISTBag(local_sip)
            local_nerd = bag.nerdm_record()
        else:
            local_nerd = read_nerd(local_sip)
    except Exception as ex:
        log.error("%s: Unable to read local SIP to determine differences: %s", local_sip, str(ex))
        return None

    local_nerd = json.loads(json.dumps(local_nerd))

    return deepdiff.DeepDiff(remote_nerd, local_nerd)

def exit_with_state(state):
    exstat = 0
    if state == status.PUBLISHED:
        exstat = 20
    elif state == status.ONHOLD:
        exstat = 21
    elif state == status.FAILED:
        exstat = 13
    elif state == status.NOT_FOUND:
        exstat = 11
    elif state in (status.PROCESSING, status.SUBMITTED):
        exstat = 12

    if exstat:
        raise SilentExit(exstat)

def summarize(stat, args, config, log):
    state = stat.get('state')
    if not state:
        raise CommandFailure(args.cmd, f"{args.sipid}: Status data is missing state!", 1)

    msg = None
    if args.outfile:
        out = open(args.outfile, 'w')
    else:
        out = sys.stdout

    try:
        if args.json:
            if not args.quiet or args.outfile:
                if args.stateonly:
                    out.write(f'"{state}"')
                else:
                    json.dump(stat, out, indent=2)
        else:
            if args.quiet and not args.outfile:
                msg = io.StringIO()
                msg.write(f"SIP {args.sipid} Summary")
                out = msg
            if args.stateonly:
                out.write(state)

            else:
                if not msg:
                    out.write("SIP ID: "+(stat.get('id') or args.sipid))

                out.write(f"\nState: {state}")
                if stat.get('message'):
                    out.write(f"\n       {stat.get('message')}")
                if stat.get('version'):
                    out.write(f"\nVersion: {stat.get('version')}")
                out.write(f"\nAIP-ID: {stat.get('aipid')}")
                out.write(f"\tDOI: {stat.get('doi')}")
                out.write(f"\nOpened: {stat.get('started')}")
                out.write(f"\tLast Updated: {stat.get('updated')}")

                if stat.get('last_published') or len(stat.get('history', [])) > 0:
                    out.write(f"\n\nPublishing History")
                    out.write("\nLast Published: ")
                    out.write(stat.get('last_published', 'never'))
                    if stat.get('last_published'):
                        out.write(" as")
                        if stat.get('pdrid'):
                            out.write(stat['pdrid'])
                        out.write(f" version {stat.get('version', 'unknown')}")

                    if len(stat.get('history', [])) > 0:
                        out.write("\nAttempts:")
                        for att in stat['history']:
                            out.write(f"\n{att.get('updated')}: {att.get('state', 'unknown state')}")
                            if att.get('state') == status.PUBLISHED:
                                out.write(f" version {att.get('version', '??')}")
                                if 'bagfiles' in att:
                                    out.write(f" ({len(att['bagfiles'])} bag file")
                                    if len(att['bagfiles']) != 1:
                                        out.write('s')
                                    out.write(f")")
                                out.write("\n   ")
                                out.write(att.get("message", "(missing message)"))
                
                if args.sip:
                    out.write("\n\nLocal copy: "+args.sip)
                    if not os.path.exists(args.sip):
                        out.write(" (not found)")
                    elif os.path.isfile(args.sip):
                        out.write(" (NERDm file)")
                    else:
                        out.write(" (SIP Bag)")

                    if args.diffs:
                        if stat.get('diffs') is None:
                            out.write("\nUnable to determine differences from copy on server")
                        elif not stat.get('diffs'):
                            out.write("\nAppears in sync with copy on server")
                        else:
                            out.write("\nDifference from server:\n")
                            pprint.pprint(stat['diffs'], out, indent=2, compact=True)

        if msg:
            log.info(msg.getvalue())
        else:
            out.write("\n")

    finally:
        if args.outfile:
            out.close()


def summarize_notfound(args, config, log):
    msg = None
    if args.outfile:
        out = open(args.outfile, 'w')
    else:
        out = sys.stdout

    try:
        if args.json:
            if not args.quiet:
                if args.stateonly:
                    out.write(f'"not found"')
                else:
                    json.dump({"id": args.sipid, "state": status.NOT_FOUND}, out, indent=2)
        else:
            if args.quiet and not args.outfile:
                msg = io.StringIO()
                msg.write(f"SIP {args.sipid} Summary")
                out = msg
            if args.stateonly:
                out.write(stat['state'])

            else:
                if not msg:
                    out.write("SIP ID: "+(args.sipid))

                out.write("\nState: not found (on server)")

                if args.sip:
                    out.write("\nLocal copy: "+args.sip)
                    if not os.path.exists(args.sip):
                        out.write(" (not found)")
                    elif os.path.isfile(args.sip):
                        out.write(" (NERDm file)")
                    else:
                        out.write(" (SIP Bag)")

        if msg:
            log.info(msg.getvalue())
        else:
            out.write("\n")

    finally:
        if args.outfile:
            out.close()

