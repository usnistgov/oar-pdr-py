"""
Provide tools creating and updating PDR data publications.  

The primary aim of this package is to produce complete SIPs that can be preserved into long-term 
storage (after conversion to an AIP) and ingested into the PDR.  Typically, the SIP takes the form 
of an unserialized BagIt bag that conforms to the NIST Preservation Bag Profile; however, this 
publishing model does not require this.  
"""
from typing import List
import io, textwrap

from ..exceptions import *
from ..preserve import CorruptedBagError
from ... import pdr as _pdr

_PUBSUBSYSNAME = "Publishing"
_PUBSUBSYSABBREV = "Pub"

class PublishSystem(_pdr.PDRSystem):
    """
    a SystemInfoMixin providing static information about the Preservation system
    """
    def __init__(self):
        super(PublishSystem, self).__init__(_PUBSUBSYSNAME, _PUBSUBSYSABBREV)

system = PublishSystem()

class PublishException(PDRException):
    """
    An exception indicating an error in the processing an SIP or SIP draft
    within a publishing process.
    """
    def __init__(self, msg=None, cause=None, sys=None):
        """
        create the exception.

        :param str   msg:  A message to override the default.
        :param Exception cause:  a caught exception that represents the underlying cause of the problem.  
        :param SystemInfoMixin sys: a SystemInfoMixin instance for the system under which the exception 
                           occurred
        """
        if not msg and not cause:
            msg = "Unknown publishing error"
        if not sys:
            sys = system.get_global_system() or system
        super(PublishException, self).__init__(msg, cause, sys)

class PublishingStateException(PublishException):
    """
    An exception indicating that a publishing process (or specifically, an SIP) is in an
    illegal or unexpected state, preventing an operation.
    """
    def __init__(self, msg=None, cause=None):
        """
        create the exception.

        :param str   msg:  A message to override the default.
        :param Exception cause:  a caught exception that represents the underlying cause of the problem.  
        """
        if not msg:
            if cause:
                msg = "Publishing state error: " + str(cause)
            else:
                msg = "Unknown Publishing System state error"
        super(PublishingStateException, self).__init__(msg, cause)

class BadSIPInputError(PublishException):
    """
    An exception indicating that a publishing client provided illegal or incompatable input as 
    part of an SIP or SIP creation.
    """
    def __init__(self, msg=None, cause=None):
        """
        create the exception.

        :param str   msg:  A message to override the default.
        :param Exception cause:  a caught exception that represents the underlying cause of the problem.  
        """
        if not msg:
            msg = "Bad SIP input"
            if cause:
                msg += ": " + str(cause)
        super(BadSIPInputError, self).__init__(msg, cause)

class UploadMethodNotSupported(BadSIPInputError):
    """
    an exception indicating that a publishing client requested an data upload method that is not 
    supported the service.  

    .. seealso:: :py:meth:`nistoar.pdr.publish.service.base.SimpleNerdmPublishingService.init_data_upload`
    """
    def __init__(self, method: str, msg=None, cause=None):
        """
        create the exception

        :param str method: the name of the method that was requested for uploading
        :param str    msg: a message to override the default
        :param Exception cause: a caught exception that represents the underlying cause of the problem.  
        """
        if not msg:
            msg = f"{method}: upload method is not supported"
            if cause:
                msg += f" ({str(cause)})"
        super(UploadMethodNotSupported, self).__init__(msg, cause)
        self.method = method

class SIPStateException(PublishingStateException):
    """
    An exception indicating that an SIP is in an illegal or unexpected state, preventing an operation.
    """
    def __init__(self, sipid: str, msg: str=None, cause=None):
        """
        create the exception.

        :param str sipid:  The ID for the SIP in the bad state
        :param str   msg:  A message to override the default.
        :param Exception cause:  a caught exception that represents the underlying cause of the problem.  
        """
        self.sipid = sipid
        if not msg:
            msg = "State error with SIP=" + sipid
            if cause:
                msg += ": " + str(cause)
            else:
                msg = "Unknown " + msg
        super(SIPStateException, self).__init__(msg, cause)

class SIPValidationFailure(SIPStateException):
    """
    An exception indicating that the SIP is not ready for a particular operation (namely, publication)
    because a validationg check shows it is invalid and/or incomplete in one or more ways.
    """
    def __init__(self, sipid: str, msg: str=None, errors: List=None):
        """
        instantiate the exception

        :param str   sipid:  The ID for the SIP in the bad state
        :param str     msg:  A message to override the default.
        :param list errors:  the validation errors detected given as a list.  An element can 
                             be either a simple explanatory string, or a 
                             jsonschema.ValidationError which can contain more details about 
                             a JSON Schema-specific error.  
        """
        if not msg:
            msg = f"SIP {sipid} is not fully valid"
            if errors:
                if len(errors) > 0:
                    msg += f": {len(errors)} validation error{'s' if len(errors) > 1 else ''} detected"
                elif hasattr(errors[0], 'message'):
                    msg += f": {errors[0].message}"
        super(SIPValidationFailure, self).__init__(sipid, msg)
        self.errors = errors or []

    @classmethod
    def format_validation_error(cls, verr, ostrm=None):
        """
        format a ValidationError object into nice text.  The formatted text will not include
        a trailing new-line character.

        :param file ostrm:  if provided, write the text to this file-like object and return None; 
                            otherwise, the formatted text will be returned.
        """
        msg = None
        if not ostrm:
            msg = io.StringIO()
            ostrm = msg

        ostrm.write("Failed validating %r for property %s:\n" %
                    (verr.validator, ".".join([str(p) for p in verr.path])))
        ostrm.write(textwrap.fill(verr.message, 75, initial_indent='    ', subsequent_indent='    '))

        if msg:
            return msg.getvalue()
        return None

    def list_formatted_errors(self):
        return [self.format_validation_error(e) if hasattr(e, 'validator') else str(e)
                for e in self.errors]
        
    def format_errors(self, ostrm=None):
        """
        format the embedded list of errors into formatted text.  The formatted text will not include
        a trailing new-line character.

        :param file ostrm:  if provided, write the text to this file-like object and return None; 
                            otherwise, the formatted text will be returned.
        """
        msg = None
        if not ostrm:
            msg = io.StringIO()
            ostrm = msg

        started = False
        for err in self.errors:
            if started:
                ostrm.write("\n")
            else:
                started = True
            ostrm.write("- ")
            if hasattr(err, 'validator'):
                # looks like a ValidationError
                self.format_validation_error(err, ostrm)
            else:
                ostrm.write(str(err))

        if msg:
            return msg.getvalue()
        return None

    def explain(self, ostrm=None):
        """
        format the full explanation of validation errors detected as text.  The formatted text 
        will not include a trailing new-line character.

        :param file ostrm:  if provided, write the text to this file-like object and return None; 
                            otherwise, the formatted text will be returned.
        """
        msg = None
        if not ostrm:
            msg = io.StringIO()
            ostrm = msg

        ostrm.write(str(self))
        ostrm.write(": \n")
        self.format_errors(ostrm)

        if msg:
            return msg.getvalue()
        return None

        
        
        
class SIPConflictError(SIPStateException):
    """
    An exception indicating that although the SIP appears to be in a legal state, that state is not 
    compatible with a requested operation.
    """
    def __init__(self, sipid, msg, cause=None):
        """
        create the exception.

        :param str sipid:  The ID for the SIP in the bad state
        :param str   msg:  A message describing the conflict
        :param Exception cause:  a caught exception that represents the underlying cause of the problem.  
        """
        super(SIPConflictError, self).__init__(sipid, msg, cause)
    
class SIPNotFoundError(SIPStateException):
    """
    An exception indicating the SIP cannot be found in the scope of current processing.  
    """
    def __init__(self, sipid, msg=None, cause=None):
        """
        create the exception.

        :param str sipid:  The ID for the SIP in the bad state
        :param str   msg:  A message to override the default.
        :param Exception cause:  a caught exception that represents the underlying cause of the problem.  
        """
        if not msg:
            msg = "SIP not found: " + sipid
            if cause:
                msg += "({0})".format(str(cause))
        super(SIPNotFoundError, self).__init__(sipid, msg, cause)
    
class UnauthorizedPublishingRequest(BadSIPInputError):
    """
    An exception indicating that a client is not authorized to publish a given SIP as 
    requested 
    """
    def __init__(self, msg=None, cause=None):
        """
        create the exception.

        :param str   msg:  A message to override the default.
        :param Exception cause:  a caught exception that represents the underlying cause of the problem.  
        """
        if not msg:
            msg = "Unauthorized publishing request"
            if cause:
                msg += ": " + str(cause)
        super(UnauthorizedPublishingRequest, self).__init__(msg, cause)
