#ifndef __SHORTCUTS_H__
#define __SHORTCUTS_H__

#ifdef __cplusplus
extern "C" {
#endif 

#include "aiocapi.h"
#include "aiocapi_types.h"


static PyObject *
Pyx__create_cancelled_error(AioCAPI* capi, PyObject *self)
{
    if (!Aio_Future_Check(capi, self)){
        // Err_ExpectedFutureType(self);
        return NULL;
    }

    PyFutureObject* fut = (PyFutureObject*)self;
    PyObject *exc;
    if (fut->fut_cancelled_exc != NULL) {
        /* transfer ownership */
        exc = fut->fut_cancelled_exc;
        fut->fut_cancelled_exc = NULL;
        return exc;
    }
    PyObject *msg = fut->fut_cancel_msg;
    if (msg == NULL || msg == Py_None) {
        exc = PyObject_CallNoArgs(capi->Exc_CancelledError);
    } else {
        exc = PyObject_CallOneArg(capi->Exc_CancelledError, msg);
    }
    return exc;
}


/* Warning, very unsafe be very careful about this as checks are required first */
static inline int Pyx__c_get_blocking(PyObject* self){
    return ((PyFutureObject*)self)->fut_blocking;
}

static inline void Pyx__c_set_blocking(PyObject* self, int value){
    ((PyFutureObject*)(self))->fut_blocking = value;
}

int Pyx__py_get_blocking(PyObject* self){
    PyObject* attr = PyObject_GetAttrString(self, "_asyncio_future_blocking");
    if (attr == NULL){
        return -1;
    }
    int ret = PyObject_IsTrue(attr);
    Py_DECREF(attr);
    return ret;
}

int Pyx__py_set_blocking(PyObject* self, int value){
    PyObject* blocking = PyBool_FromLong(value);
    if (blocking == NULL){
        return -1;
    }
    if (PyObject_SetAttrString(self, "_asyncio_future_blocking", blocking) < 0){
        return -1;
    }
    return 0;
}

/* Simillar to Python's SendResult it's used incase limited-api is utilized.*/
typedef enum  {
    GEN_RETURN = 0,
    GEN_ERROR = -1,
    GEN_NEXT = 1,
} UVTASK_GEN_STATUS;

static inline int
gen_status_from_result(PyObject **result)
{
    if (*result != NULL) {
        return PYGEN_NEXT;
    }
    if (_PyGen_FetchStopIterationValue(result) == 0) {
        return PYGEN_RETURN;
    }

    assert(PyErr_Occurred());
    return PYGEN_ERROR;
}

/* handles task stepping more efficiently than what cython can offer. */
static PyObject* Task_Step(
    AioCAPI* capi,
    PyObject* self,
    PyObject* exc,
    PyObject* coro, 
    int* status,
    PyObject* cancel_msg,
    int *must_cancel
){
#if PY_VERSION_HEX < 0x030C0000    
    PyObject* et, *ev, *tb;
#endif
    PyObject* result = NULL;
    int gen_status = GEN_ERROR;
    int tmp;

    if (exc == NULL || Py_IsNone(exc)){
        gen_status = PyIter_Send(coro, Py_None, &result);
    } else {
        PyObject* throw = PyUnicode_InternFromString("throw");
        if (throw == NULL){
            *status = GEN_ERROR;
            return NULL;
        }
        result = PyObject_CallMethodOneArg(coro, throw, exc);
        gen_status = gen_status_from_result(&result);
    }
    /* Use GEN_NEXT otherwise use whatever else comes our way... */
    *status = gen_status;

    if (gen_status == GEN_RETURN || gen_status == GEN_ERROR){
        if (result != NULL){
            /* The error is StopIteration and that means that
               the underlying coroutine has resolved */

            if (*must_cancel) {
                // Task is cancelled right before coro stops.
                *must_cancel = 0;
                tmp = Aio_Future_Cancel(capi, self, cancel_msg);
            }
            else {
                tmp = Aio_Future_SetResult(capi, self, result);
            }

            Py_DECREF(result);

            if (tmp < 0) {
                *status = GEN_ERROR;
                return NULL;
            }
            Py_RETURN_NONE;
        }

        if (PyErr_ExceptionMatches(capi->Exc_CancelledError)){
            /* Cancelled Error */
            #if PY_VERSION_HEX >= 0x030C0000
                /* 3.12+ */
                exc = PyErr_GetRaisedException();
                assert(exc);

                PyFutureObject *fut = (PyFutureObject*)self;
                /* transfer ownership */
                fut->fut_cancelled_exc = exc;
            #else
                /* 3.11 */
                PyErr_Fetch(&et, &ev, &tb);
                assert(et);
                PyErr_NormalizeException(&et, &ev, &tb);
                if (tb != NULL) {
                    PyException_SetTraceback(ev, tb);
                    Py_DECREF(tb);
                }
                Py_XDECREF(et);

                PyFutureObject *fut = (PyFutureObject*)self;
                /* transfer ownership */
                fut->fut_cancelled_exc = ev;
            #endif

            if (Aio_Future_Cancel(capi, self, NULL) < 0){
                *status = GEN_ERROR;
                return NULL;
            }
            /* Tell the task that it's over */
            *status = GEN_RETURN;
            Py_RETURN_NONE;
        }
        /* TODO: Remove version guards when 3.11 support is dropped */
        #if PY_VERSION_HEX >= 0x030C0000
            /* 3.12+ */
            exc = PyErr_GetRaisedException();
            assert(exc);
            if (Aio_Future_SetException(capi, self, exc)){
                Py_DECREF(exc);
                *status = GEN_ERROR;
                return NULL;
            }
            if (PyErr_GivenExceptionMatches(exc, PyExc_KeyboardInterrupt) ||
                PyErr_GivenExceptionMatches(exc, PyExc_SystemExit))
            {
                /* We've got a KeyboardInterrupt or a SystemError; re-raise it */
                PyErr_SetRaisedException(exc);
                *status = GEN_ERROR;
                return NULL;
            }
            Py_DECREF(exc);
            *status = GEN_RETURN;
            Py_RETURN_NONE;
        #else
            /* 3.11 */
            
            PyErr_Fetch(&et, &ev, &tb);
            assert(et);
            PyErr_NormalizeException(&et, &ev, &tb);
            if (tb != NULL) {
                PyException_SetTraceback(ev, tb);
            }
            // Were using a slightly faster path than what 3.11 has for Python Tasks...
            if (Aio_Future_SetException(capi, self, ev)) {
                /* An exception in Task.set_exception() */
                Py_DECREF(et);
                Py_XDECREF(tb);
                Py_XDECREF(ev);
                return NULL;
            }

            if (PyErr_GivenExceptionMatches(et, PyExc_KeyboardInterrupt) ||
                PyErr_GivenExceptionMatches(et, PyExc_SystemExit))
            {
                /* We've got a KeyboardInterrupt or a SystemError; re-raise it */
                PyErr_Restore(et, ev, tb);
                *status = GEN_ERROR;
                return NULL;
            }
            Py_DECREF(et);
            Py_XDECREF(tb);
            Py_XDECREF(ev);
            *status = GEN_RETURN;
            Py_RETURN_NONE;
        #endif
    }
    /* it's now left up to us to handle the results. */
    return result;
}





#ifdef __cplusplus
}
#endif 

#endif // __SHORTCUTS_H__