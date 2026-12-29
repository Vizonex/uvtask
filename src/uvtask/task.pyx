from uvloop.loop cimport Loop, UVIdle, method_t, Handle, UVHandle
cimport aiocapi
from cpython.contextvars cimport PyContext_CopyCurrent
from cpython.genobject cimport PyGen_Check
import asyncio
import types
import inspect
from asyncio import tasks, base_tasks

aiocapi.import_aiocapi()

cdef extern from "Python.h":
    # Call a callable Python object callable with exactly
    # 1 positional argument arg and no keyword arguments.
    # Return the result of the call on success, or raise
    # an exception and return NULL on failure.
    object PyObject_CallOneArg(object callable, object arg)

# XXX: we cannot subclass from Task directly
# because it's __step funciton always calls loop.call_soon and __step is 
# not a public function in C so everything must be done by us.
# But at least we get to control more of the logic being done :)

# Items That will be needed later...
# be will making missing items into properties.
# {'uncancel', '_log_destroy_pending', '_coro', '_fut_waiter', 'get_name', 'task_must_cancel', 'get_coro', 'set_name', 'cancelling', 'get_stack', 'print_stack'}


# Expose underlying types (This is for a speedboost)
cdef _all_tasks = tasks._all_tasks
cdef dict _current_tasks = tasks._current_tasks
cdef GenericAlias = types.GenericAlias
cdef _task_repr = base_tasks._task_repr
cdef _task_get_stack = base_tasks._task_get_stack
cdef _task_print_stack = base_tasks._task_print_stack
cdef InvalidStateError = asyncio.InvalidStateError
cdef CancelledError = asyncio.CancelledError
cdef isgenerator = inspect.isgenerator
# were done with these now, you served your purpose :)
del tasks
del base_tasks
del types


# Cythonize this more unexposed stuff
cdef object _register_task(task):
    """Register a new task in asyncio as executed by loop."""
    _all_tasks.add(task)


cdef object _enter_task(Loop loop, object task):
    current_task = _current_tasks.get(loop)
    if current_task is not None:
        raise RuntimeError(f"Cannot enter into task {task!r} while another "
                           f"task {current_task!r} is being executed.")
    _current_tasks[loop] = task


cdef object _leave_task(loop, task):
    current_task = _current_tasks.get(loop)
    if current_task is not task:
        raise RuntimeError(f"Leaving task {task!r} does not match "
                           f"the current task {current_task!r}.")
    del _current_tasks[loop]


# XXX: uvloop doesn't have this item exposed and we need it to
# make our handles 
cdef Handle new_MethodHandle(
    Loop loop, str name, method_t callback, object context,
    object bound_to
):
    cdef Handle handle
    handle = Handle.__new__(Handle)
    handle._set_loop(loop)
    handle._set_context(context)

    handle.cb_type = 2
    handle.meth_name = name

    handle.callback = <void*> callback
    handle.arg1 = bound_to

    return handle


cdef extern from "shortcuts.h":
    ctypedef enum UVTASK_GEN_STATUS:
        GEN_RETURN = 0
        GEN_ERROR = -1
        GEN_NEXT = 1

    object Pyx__create_cancelled_error(aiocapi.AioCAPI* capi, object self)
    bint Pyx__c_get_blocking(object self) noexcept
    void Pyx__c_set_blocking(object self, bint value) noexcept
    bint Pyx__py_get_blocking(object self) except -1
    int Pyx__py_set_blocking(object self, bint value) except -1
    object Task_Step(aiocapi.AioCAPI* capi, 
        object self,
        object exc,
        object coro,
        int* status,
        object cancel_msg,
        bint* must_cancel
    )


cdef inline object maybe_c_result(object fut):
    if aiocapi.Future_Check(fut):
        return aiocapi.Future_GetResult(fut)
    else:
        return fut.result()


# cdef class UVTaskWaker:
#     cdef UVTask task

#     def __call__(self, *args, **kwargs):
#         self.task.__wake()

#     @staticmethod
#     cdef UVTaskWaker new(UVTask task):
#         cdef UVTaskWaker waker = UVTaskWaker.__new__(UVTaskWaker)
#         waker.task = task
#         return waker



cdef bint maybe_cfuture_cancel(object fut, object msg) except -1:
    # This could be a sync_socketreader or writer so be sure 
    # we relay that type if needed.
    if aiocapi.Future_CheckExact(fut):
        return aiocapi.Future_Cancel(fut, msg)
    else:
        return <bint>fut.cancel(msg)

cdef object maybe_c_getloop(object fut):
    if aiocapi.Future_Check(fut):
        return aiocapi.Future_GetLoop(fut)
    else:
        return fut.get_loop()

# enum flags can be surprising faster checks than calling
# aiocapi.Future_Check or isinstance everytime.
# This leads to faster performance in the long run.
# ctypedef enum waiter_type_t:
#     # Used to determine the approch given for a provided task_waiter
#     WT_UNK = -1 # unknown (Does nothing)
#     WT_PY = 0 # Pure Python Calls (Slowest)
#     WT_C = 1
    # Kept here if we need to use this instead of WT_C
    # WT_CFUT = 1 # Pure C Future (Not a Task or UVTask)
    # WT_UVTASK = 2 # Cython UVTask (Also Fast)
    # WT_TASK = 3 # Pure C Task (Kind of Rare)


cdef object __add_py_future_done_cb(UVTask task, object fut):
    # task.task_waiter_type = WT_PY
    fut.add_done_callback(task._wake)
    task.__idle_stop()

cdef object __add_c_future_done_cb(UVTask task, object fut):
    aiocapi.Future_AddDoneCallbackNoContext(fut, task._wake)
    # suspend.
    task.__idle_stop()



cdef class UVTask(aiocapi.Future):
    cdef:
        UVIdle idle
        # we have a different way of handling the next steps.
        object _step_arg
        Loop __loop
        # Objects copied from python 3.11
        object task_fut_waiter
        object task_coro
        object task_name
        object task_context
        bint task_must_cancel
        int task_log_destroy_pending
        int task_num_cancels_requested
        object task_cancel_message
        
        # NOT IN normal asyncio but we use this as an extra speedboost.
        object task_coro_send_func
        object task_coro_throw_func
        # waiter_type_t task_waiter_type


    def __init__(
        self,
        object coro,
        *,
        object loop = None,
        object name = None,
        object context = None,
    ) -> None:
        # initilaize future object
        super().__init__(loop=loop)
        if self._source_traceback:
            del self._source_traceback[-1]
        
        # hold onto the real event loop
        self.__loop = <Loop>self._loop

        if not aiocapi.IsCoroutine(coro):
            # raise after Future.__init__(), attrs are required for __del__
            # prevent logging for pending task in __del__
            self.task_log_destroy_pending = False
            raise TypeError(f"a coroutine was expected, got {coro!r}")
        
        if name is None:
            # TODO: built-in counter system with a 64 bit integer for names...
            self.task_name = f'UVTask'
        else:
            self.task_name = str(name)

        self.task_num_cancels_requested = 0
        self.task_must_cancel = False
        self.task_cancel_message = None
        self.task_fut_waiter = None
        # self.task_waiter_type = WT_UNK # Unknown type.
        self.task_coro = coro
        # there will always the a garantee for these coroutine functions to exist.
        self.task_coro_throw_func = coro.throw
        self.task_coro_send_func = coro.send
        if context is None:
            self.task_context = PyContext_CopyCurrent()
        else:
            self.task_context = context

        # _step_arg should be nothing unless an expection
        # needs calling on the next frame...
        self._step_arg = None
        
        self.idle = UVIdle.new(
            self.__loop, 
            new_MethodHandle(
                self.__loop, 
                "UVTask.__on_idle", 
                <method_t>self.__on_idle, 
                self.task_context,
                self
            )
        )
        # start on the next frame.

        self.__idle_start()
        _register_task(self)

    @property
    def _name(self):
        return self.task_name
    
    @property
    def _num_cancels_requested(self):
        return self.task_num_cancels_requested
    
    @property
    def _must_cancel(self):
        return self.task_must_cancel
    
    @property
    def _fut_waiter(self):
        return self.task_fut_waiter
    
    @property
    def _coro(self):
        return self.task_coro
    
    @property
    def _context(self):
        return self._context

    def __del__(self):
        if (not aiocapi.Future_Done(self)) and self.task_log_destroy_pending:
            context = {
                'task': self,
                'message': 'Task was destroyed but it is pending!',
            }
            if self._source_traceback:
                context['source_traceback'] = self._source_traceback
            self.__loop.call_exception_handler(context)
        # stop the handle (if running) and close it...
        self.idle.stop()
        self.idle._close()
        super().__del__()

    __class_getitem__ = classmethod(GenericAlias)

    def __repr__(self):
        return _task_repr(self)

    def get_coro(self):
        return self.task_coro

    def get_name(self):
        return self.task_name

    def set_name(self, value):
        self.task_name = str(value)

    def set_result(self, result):
        raise RuntimeError('Task does not support set_result operation')

    def set_exception(self, exception):
        raise RuntimeError('Task does not support set_exception operation')

    def get_stack(self, *, limit=None):
        """Return the list of stack frames for this task's coroutine.

        If the coroutine is not done, this returns the stack where it is
        suspended.  If the coroutine has completed successfully or was
        cancelled, this returns an empty list.  If the coroutine was
        terminated by an exception, this returns the list of traceback
        frames.

        The frames are always ordered from oldest to newest.

        The optional limit gives the maximum number of frames to
        return; by default all available frames are returned.  Its
        meaning differs depending on whether a stack or a traceback is
        returned: the newest frames of a stack are returned, but the
        oldest frames of a traceback are returned.  (This matches the
        behavior of the traceback module.)

        For reasons beyond our control, only one stack frame is
        returned for a suspended coroutine.
        """
        return _task_get_stack(self, limit)


    def print_stack(self, *, limit=None, file=None):
        """Print the stack or traceback for this task's coroutine.

        This produces output similar to that of the traceback module,
        for the frames retrieved by get_stack().  The limit argument
        is passed to get_stack().  The file argument is an I/O stream
        to which the output is written; by default output is written
        to sys.stderr.
        """
        return _task_print_stack(self, limit, file)

    # cpdef bint done(self):
    #     return aiocapi.Future_Done(self)


    cpdef cancel(self, msg=None):
        """Request that this task cancel itself.

        This arranges for a CancelledError to be thrown into the
        wrapped coroutine on the next cycle through the event loop.
        The coroutine then has a chance to clean up or even deny
        the request using try/except/finally.

        Unlike aiocapi.Future_Cancel, this does not guarantee that the
        task will be cancelled: the exception might be caught and
        acted upon, delaying cancellation of the task or preventing
        cancellation completely.  The task may also return a value or
        raise a different exception.

        Immediately after this method is called, Task.cancelled() will
        not return True (unless the task was already cancelled).  A
        task will be marked as cancelled when the wrapped coroutine
        terminates with a CancelledError exception (even if cancel()
        was not called).

        This also increases the task's count of cancellation requests.
        """
        self.task_log_traceback = False
        if aiocapi.Future_Done(self):
            return False
        self.task_num_cancels_requested += 1
        # These two lines are controversial.  See discussion starting at
        # https://github.com/python/cpython/pull/31394#issuecomment-1053545331
        # Also remember that this is duplicated in _asynciomodule.c.
        # if self._num_cancels_requested > 1:
        #     return False
        if self.task_fut_waiter is not None:
            
            if maybe_cfuture_cancel(self.task_fut_waiter, msg):
                # Leave self._fut_waiter; it may be a Task that
                # catches and ignores the cancellation so we may have
                # to cancel it again later.
                return True
        # It must be the case that self.__step is already scheduled.
        self.task_must_cancel = True
        self.task_cancel_message = msg
        return True

    def cancelling(self):
        """Return the count of the task's cancellation requests.

        This count is incremented when .cancel() is called
        and may be decremented using .uncancel().
        """
        return self.task_num_cancels_requested

    def uncancel(self):
        """Decrement the task's count of cancellation requests.

        This should be called by the party that called `cancel()` on the task
        beforehand.

        Returns the remaining number of cancellation requests.
        """
        if self.task_num_cancels_requested > 0:
            self.task_num_cancels_requested -= 1
        return self.task_num_cancels_requested


    cpdef object _wake(self, object fut):
        if self.task_fut_waiter:
            try:
                maybe_c_result(self.task_fut_waiter)
            except BaseException as e:
                # this may also be cancellation so bring it to us
                # for the next UV Callback.
                self._step_arg = e

            # reset held future
            self.task_fut_waiter = None
        
        # restart with new system.
        self.idle.start()

    # have cython use integer checks to eliminate some object usage.
    cdef int __handle_c_future(self, object result) except -1:
        if aiocapi.Future_GetLoop(result) != self.__loop:
            self._step_arg = RuntimeError(
                f'Task {self!r} got Future '
                f'{result!r} attached to a different loop'
            )
        elif Pyx__c_get_blocking(result):
            if result is self:
                self._step_arg = RuntimeError(
                    f'Task cannot await on itself: {self!r}')
            else:
                Pyx__c_set_blocking(result, False)
                __add_c_future_done_cb(self, result)
                self.task_fut_waiter = result
                if self.task_must_cancel:
                    # we're a C Future so try and cancel it clean.
                    aiocapi.Future_Cancel(self, self.task_cancel_message)
                    self.task_must_cancel = False

        else:
            self._step_arg = RuntimeError(
                f'yield was used instead of yield from '
                f'in task {self!r} with {result!r}')
        return 0
    
    cdef int __handle_py_future(self, object result) except -1:
        if result.get_loop() != self.__loop:
            self._step_arg = RuntimeError(
                f'Task {self!r} got Future '
                f'{result!r} attached to a different loop'
            )
        elif Pyx__py_get_blocking(result):
            if result is self:
                self._step_arg = RuntimeError(
                    f'Task cannot await on itself: {self!r}')
            else:
                Pyx__py_set_blocking(result, False)
                __add_py_future_done_cb(self, result)
                self.task_fut_waiter = result
                if self.task_must_cancel:
                    if self.task_fut_waiter.cancel(self.task_cancel_message):
                        self.task_must_cancel = False
        else:
            self._step_arg = RuntimeError(
                f'yield was used instead of yield from '
                f'in task {self!r} with {result!r}')
        return 0

    # # sections are split up to be less confusing than
    # # asyncio.Task and it's C extension.
    # # These will however be moved to C in a later version.
    # cdef object __coro_send(self):
    #     return self.task_coro.send(None)

    # cdef object __coro_throw(self, object exc):
    #     return self.task_coro.throw(exc)

    # UVIdle Controls. 
    cdef object __idle_start(self):
        self.idle.start()
    
    cdef object __idle_stop(self):
        self.idle.stop()

    # NOTE: Context is already entered into by this point.
    cdef object __on_idle(self):
        # pump the heart.
        self.__step(self._step_arg)

    # This is where the fun begins...
    cdef int __step(self, object exc) except -1:
        # TODO: More of this logic should be moved to C so that
        # we can get a higher speedboost.
        cdef:
            object result
            bint blocking
            int status

        if aiocapi.Future_Done(self):
            raise InvalidStateError(
                f'_step(): already done: {self!r}, {exc!r}'
            )

        if self.task_must_cancel:
            if not isinstance(exc, CancelledError):
                exc = Pyx__create_cancelled_error(aiocapi.AioAPI, self)
            self.task_must_cancel = False

        _enter_task(self.__loop, self)

        try:
            result = Task_Step(
                aiocapi.AioAPI, 
                self,
                exc,
                self.task_coro,
                &status,
                self.task_cancel_message,
                &self.task_must_cancel
            )
            # status will always be set to GEN_ERROR if an exception is raised
            # we don't have one here so GEN_RETURN is the only check we need
            # to take care of.
            if status == GEN_RETURN:
                self.idle.stop()
                return 0
        except:
            if status == GEN_RETURN:
                self.idle.stop()
                return 0
            elif status == GEN_ERROR:
                self.idle.stop()
                # we have do have exception to raise...
                return -1
        else:
            # Unlike how asyncio behaves we reordered the result
            # to the top to keep things simplistic. See if that does anything.
            # or changes up the current benchmarks at all...
            if aiocapi.Future_Check(result):
                self.__handle_c_future(result)

            
            elif result is None:
                # Bare yield relinquishes control for one event loop iteration.
                # unlike asyncio just wait for the next idle cycle...
                return 0
            
            elif hasattr(result, "_asyncio_future_blocking"):
                self.__handle_py_future(result)

            elif PyGen_Check(result):
                # Yielding a generator is just wrong.
                self._step_arg = RuntimeError(
                    f'yield was used instead of yield from for '
                    f'generator in task {self!r} with {result!r}')

            else:
                # Yielding something else is an error.
                self._step_arg = RuntimeError(f'Task got bad yield: {result!r}')
            return 0
        finally:
            _leave_task(self.__loop, self)
        return 0


