"""
A pdrpub subcommand used for locally validating an SIP's NERDm metadata
"""
import logging, argparse, os, shutil, tempfile, re, io, textwrap, sys
from typing import Mapping
from logging import Logger
from pathlib import Path

from nistoar.base.config import ConfigurationException
from nistoar.pdr import find_etc_dir
from nistoar.pdr.utils.cli import CommandFailure, explain
from nistoar.pdr.cli.pdrpub import comm as pdrpub
import nistoar.nerdm.validate as val

default_name = "validate"
help = "validate the NERDm metadata in a local SIP"
description = \
"""The command allows you to validate that an SIP metadata record is compliant with the NERDm schema
prior to submitting it to the publishing service.  Typically the SIP has already been established on 
local disk via the initupd command; however, it could be generated via other means.  This command 
operates either on a single file (with the ".json" file extension) containing NERDm metadata or on
an SIP metadata bag.  In the latter case, the full NERDm metadata is extracted and evaluated.   

When the input is invalid, this command will print the errors to the terminal (unless -q is set) and 
exit with a value of 1; if the record is valid, the command exist with 0.  Other exit values indicate 
a problem preventing evaluation (like the SIP not found).  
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
    p.add_argument("--schema-dir", metavar='DIR', type=str, dest='schemadir',
                   help="the path to a directory containing the NERDm schema files.  If not provided, "+
                        "this defaults either to $OAR_ETC_DIR/schemas or, otherwise, the default "+
                        "system location.")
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

    schemadir = args.schemadir
    if not schemadir:
        schemadir = config.get('schema_dir')
    if not schemadir:
        etcdir = os.environ.get('OAR_ETC_DIR')
        if not etcdir:
            etcdir = find_etc_dir(config)
        if etcdir:
            schemadir = os.path.join(etcdir, "schemas")
    if not schemadir:
        raise CommandFailure(args.cmd, "Unable to find schema directory (use --schema-dir)", 8)
    if not os.path.isdir(schemadir):
        raise CommandFailure(args.cmd, schemadir+": schema dir does not exist as a directory", 8)

    nerd = pdrpub.load_local_nerdm(args.sip, args.cmd)
    results = val.validate(nerd, schemadir, strict=True)
    if results:
        results = uniquify_errors(results)

    if not args.quiet:
        if not results:
            print(f"NERDm metadata for SIP {os.path.basename(args.sip)} is valid.")
        else:
            print(f"{str(len(results))} validation error{'s' if len(results) > 1 else ''} found:")
            for prob in results:
                format_validation_error(prob, sys.stdout)
    else:
        if not results:
            log.info("NERDm metadata for SIP %s is valid", os.path.basename(args.sip))
        else:
            log.error("SIP %s: validation error%s found:", os.path.basename(args.sip),
                      's' if len(results) > 1 else '')
            for prob in results:
                log.warning(format_validation_error(prob))

    if results:
        raise CommandFailure(args.cmd, "Not valid", 1)

                                 
def format_validation_error(verr, ostrm=None):
    from jsonschema._utils import format_as_index

    msg = None
    if not ostrm:
        msg = io.StringIO()
        ostrm = msg

    ostrm.write("- Failed validating %r for property %s:\n" %
                (verr.validator, ".".join([str(p) for p in verr.path])))
    ostrm.write(textwrap.fill(verr.message, 75, initial_indent='    ', subsequent_indent='    '))
    if not msg:
        ostrm.write("\n\n")

    if msg:
        return msg.getvalue()
    return None

def same_errors(err1, err2):
    """
    return True if the two given ValidationError instances describe the same error
    """
    return bool(err1.message     == err2.message        and
                err1.path        == err2.path           and
#                err1.schema_path == err2.schema_path    and
                err1.instance    == err2.instance)

def error_matched_in(err1, errors):
    for err2 in errors:
        if same_errors(err1, err2):
            return True
    return False

def uniquify_errors(errors):
    out = []
    for err in errors:
        if not error_matched_in(err, out):
            out.append(err)
    return out

