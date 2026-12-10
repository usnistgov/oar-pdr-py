"""
"""
from .cmd import *

args = None
try:
    prog = os.path.splitext(os.path.basename(sys.argv[0]))[0]
    if prog == "__main__":
        prog = os.path.basename(os.path.dirname(sys.argv[0]))
    if not prog or prog == '.':
        prog = "pdrpub"
    args = main(prog, sys.argv[1:])
    sys.exit(0)
except cli.SilentExit as ex:
    sys.exit(ex.stat)
except cli.CommandFailure as ex:
    logging.getLogger(f"{prog} {ex.cmd}").critical(str(ex))
    sys.exit(ex.stat)
except ConfigurationException as ex:
    logging.getLogger(f"{prog} {ex.cmd}").critical("Config error: "+str(ex))
    sys.exit(4)
except Exception as ex:
    logging.getLogger(f"{prog}").exception(ex)
    sys.exit(200)

