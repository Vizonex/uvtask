from uvloop.loop cimport Loop, UVIdle
from .includes.asyncio_types cimport Future

import asyncio

# XXX: we cannot subclass from Task directly
# because it's __step funciton always calls loop.call_soon so everything must be done by us.
# But at least we get to control more of the logic being done :)

# Items That will be needed 
# {'uncancel', '_log_destroy_pending', '_coro', '_fut_waiter', 'get_name', '_must_cancel', 'get_coro', 'set_name', 'cancelling', 'get_stack', 'print_stack'}

cdef class UVTask(Future):
    cdef:
        UVIdle idle
        Loop __loop

    # TODO:
    # def __init__(
    #     self,
    #     object coro
    #     *,
    #     object loop = None,
    #     object name = None,
    #     object context = None,
    # ) -> None:
    #     super().__init__()


