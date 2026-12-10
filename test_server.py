import asyncio
from aiohttp import web, ClientSession
from server import create_app

async def test():
    runner = web.AppRunner(create_app()); await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0); await site.start()
    url = 'http://127.0.0.1:'+str(site._server.sockets[0].getsockname()[1])
    h = 'durak-online-room-v11-123456'; g = 'durak-online-guest-v11-'+'a'*32; l = 'durak-online-list-v11-'+'b'*32
    try:
        async with ClientSession() as s:
            async def connect(ident):
                return await s.ws_connect(url+'/peerjs?id='+ident)
            async def recv(w): return await w.receive_json(timeout=3)
            async def update(public=True, players=1, started=False):
                await host.send_json({'type':'ROOM','name':'Test','public':public,'players':players,'capacity':4,'variant':'both','started':started})
                await host.send_json({'type':'LIST'}); return (await recv(host))['rooms']
            async with s.get(url+'/health') as r: assert (await r.json())['ok']
            host=await connect(h); guest=await connect(g); listing=await connect(l)
            for w in (host,guest,listing): assert (await recv(w))['type']=='OPEN'
            dup=await connect(h); assert (await recv(dup))['type']=='ID-TAKEN'; await dup.close()
            assert await update(False)==[]
            assert (await update())[0]['code']=='123456'
            await listing.send_json({'type':'LIST'}); assert (await recv(listing))['rooms'][0]['variant']=='both'
            payload={'connectionId':'x','sdp':{'type':'offer','sdp':'fake-test-only'}}
            await guest.send_json({'type':'OFFER','src':'spoof','dst':h,'payload':payload}); m=await recv(host); assert m['src']==g and m['payload']==payload
            await host.send_json({'type':'ANSWER','dst':g,'payload':{'connectionId':'x'}}); assert (await recv(guest))['src']==h
            assert await update(players=4)==[]
            await guest.send_json({'type':'OFFER','dst':h,'payload':payload}); assert (await recv(guest))['type']=='LEAVE'
            assert await update(started=True)==[]
            assert await update()
            await host.close(); await asyncio.sleep(.1)
            await listing.send_json({'type':'LIST'}); assert (await recv(listing))['rooms']==[]
            await guest.send_json({'type':'OFFER','dst':h,'payload':payload}); assert (await recv(guest))['type']=='EXPIRE'
            await guest.close(); await listing.close()
    finally: await runner.cleanup()
    print('PASS: health, duplicate IDs, private/public, listing, signaling, full, started, disconnect, missing room')

if __name__=='__main__': asyncio.run(test())
