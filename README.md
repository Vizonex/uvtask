# uvtask
Drop-in [uvloop](https://github.com/MagicStack/uvloop) extension delivers task objects with better performance. 
It is a new python library that is coming soon. It will use a couple lengthly workarounds to get `uvloop.loop` 
to compile with uvtask in the meantime until uvloop gains better support for cython exposure.


## How does it function?
uvloop's internal `UVIdle` can be used instead of allocating a bunch of temporary handles
on every asynchronous coroutine step which results in faster asynchronous code over all.

![Alt text](UVIdle-Graph.png)


### Can this be used with other eventloops?

No, it's mostly going to be a uvloop exclusive quirk (unless you subclassed off uvloop's 
internal `Loop` object) but it's a useful extension that I plan to experiment around with 
and then possibly put back into uvloop itself later on like how [winloop](https://github.com/Vizonex/winloop) 
was a temporary project for testing windows support and is now in process of being put 
back into uvloop.

