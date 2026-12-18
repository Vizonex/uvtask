# Module is inspired by cpython/array.pxd which is a cython module
# which does something simillar to what is done here.
# NOTE: PEP Proposal is coming soon so hopefully this setup can be 
# upgraded soon...

cdef extern from "asyncio_types.h":
    """
/* part of asyncio_types.pxd */
typedef enum fut_state FutureState;
    """
    ctypedef enum FutureState:
        STATE_PENDING = 0
        STATE_CANCELLED = 1
        STATE_FINISHED = 2

    ctypedef struct FutureObj:
        FutureState fut_state
        pass

    ctypedef struct TaskObj:
        pass

    # XXX: I'm using a broken and abandoned vs-code tool that
    # helps me read these items called cyright if you see
    # many ignore thingies, now you know.
    ctypedef extern class _asyncio.Future [object FutureObj]: # type: ignore 
        cdef: # type: ignore
            FutureState _state "fut_state" # type: ignore
        pass # type: ignore

    ctypedef extern class _asyncio.Task [object TaskObj]: # type: ignore
        pass # type: ignore
