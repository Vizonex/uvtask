# uvtask
Drop-in [uvloop](https://github.com/MagicStack/uvloop) extension delivers task objects with better performance. 
It is a new python library that is coming soon. 

## How does it compile?
It complies with a couple lengthily workarounds to get `uvloop.loop`  to compile with uvtask in the meantime until 
uvloop gains better support for cython exposure. For now it will use the new windows fork I made for 
[uvloop](https://github.com/Vizonex/uvloop/tree/win) until the uvloop maintainers can get around to merging 
windows support into uvloop itself, as for what doesn't work (C Headers and stuff that is uvloop related is 
being moved here so that my project at least compiles for now) all of these items listed buys me time to prepare 
the library as well as test it until everything else is in place :)


## How does it function?
uvloop's internal `UVIdle` can be used instead of allocating a bunch of temporary handles
on every asynchronous coroutine step which results in faster asynchronous code over all.

![Alt text](UVIdle-Graph.png)

## Performance 

Performance can varies from project to project. `UVTask` is better suited at the moment for handling background noise because `uvloop.Loop._on_idle` takes the spotlight first by draining all of the ready handles perhaps if the logic were changed such as limiting the amount of ready handles that can be fired each time, Then  `UVTask` would beat the normal `Task` object in benchmarks, currently they are around even with a couple milliseconds being given to the standard Task object.

However `UVTask` could be better suited for cleaning up some of the bigger memory footprints at your code might leave behind and if you know that you asynchronous funcitons you plan to run have a larger lifespan.


## How to use
Loop factory setup features coming soon, I'm getting close...

```python
import asyncio

import uvloop

from uvtask import UVTask


async def work():
    await asyncio.sleep(0.1)
    return 1

async def run():
    i = UVTask(work())
    print(i)
    result = await i
    print(result)


if __name__ == "__main__":
    uvloop.run(run())
```

### Can this be used with other eventloops?

No, it's mostly going to be a uvloop exclusive quirk (unless you subclassed off uvloop's 
internal `Loop` object) but it's a useful extension that I plan to experiment around with 
and then possibly put back into uvloop itself later on like how [winloop](https://github.com/Vizonex/winloop) 
was a temporary project for testing windows support and is now in process of being put 
back into uvloop.



