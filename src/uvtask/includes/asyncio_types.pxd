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
        pass

    ctypedef struct TaskObj:
        pass

    ctypedef extern class _asyncio.Future [object FutureObj]: # type: ignore 
        pass # type: ignore

    ctypedef extern class _asyncio.Task [object TaskObj]: # type: ignore
        pass # type: ignore
