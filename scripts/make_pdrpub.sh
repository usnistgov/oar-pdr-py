#! /bin/bash
#
#  make_pdrpub.sh -- make the pdrpub command as a standalone zipapp
#
#  Usage: make_pdrpub.sh
#
prog=`basename $0`
execdir=`dirname $0`
[ "$execdir" = "" -o "$execdir" = "." ] && execdir=$PWD
PACKAGE_DIR=`(cd $execdir/.. > /dev/null 2>&1; pwd)`
set -e

[ -n "$PDRPUB_APP" ] || PDRPUB_APP=scripts/pdrpub.pyz

[ -z "$VIRTUAL_ENV" ] || source $VIRTUAL_ENV/bin/activate

pkgdir=`basename $execdir`
[ -f $pkgdir/python/setup.py ] || pkgdir=$PWD
[ -f $pkgdir/python/setup.py ] || {
    echo "Cannot find python/setup.py"
    exit 2
}
set -x
cd $pkgdir
[ \! -f "$PDRPUB_APP" ] || rm $PDRPUB_APP

(cd python; python setup.py build)

mkdir -p python/build/pdrpub
rsync -az metadata/python/build/lib/nistoar python/build/pdrpub
rsync -az python/build/lib/nistoar python/build/pdrpub
pip install -r scripts/pdrpub-requirements.txt --target python/build/pdrpub
python -m zipapp -p '/usr/bin/python3' \
       -m nistoar.pdr.cli.pdrpub.__main__:main \
       -o scripts/pdrpub.pyz python/build/pdrpub

