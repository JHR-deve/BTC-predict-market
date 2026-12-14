"""Run a separate public-market listener; close its browser once and verify recovery."""
import asyncio
import time
from unittest.mock import patch
from playwright.async_api import BrowserType
from feed import watch

async def verify():
    start=int(time.time())//300*300
    if time.time()-start>240:
        start+=300
    browsers=[]
    ready=asyncio.Event()
    recovered=asyncio.Event()
    failures=[]
    original=BrowserType.launch
    async def tracked(browser_type,*args,**kwargs):
        browser=await original(browser_type,*args,**kwargs)
        browsers.append(browser)
        return browser
    def read(_,meta,book):
        age=time.time()-book["updateTimestampMs"]/1000
        if not -.5<=age<=3 or not (book["asks"] and book["bids"]):
            return False
        (ready if len(browsers)==1 else recovered).set()
        return True
    with patch.object(BrowserType,"launch",tracked):
        listener=asyncio.create_task(watch(start,read,lambda _,msg:failures.append(msg)))
        try:
            await asyncio.wait_for(ready.wait(),40)
            began=time.monotonic()
            await browsers[0].close()
            await asyncio.wait_for(recovered.wait(),45)
            assert failures
            print(f"First fresh book after forced disconnect: {time.monotonic()-began:.2f}s; restarts={len(browsers)-1}")
        finally:
            listener.cancel()
            await asyncio.gather(listener,return_exceptions=True)

if __name__=="__main__":asyncio.run(verify())
