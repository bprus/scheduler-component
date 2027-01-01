"""Discrete-event simulation: real TimerHandler + real coordinator workday methods, fake clock.

Usage: python dev/simulate_workday.py <checkout>
"""
import sys,asyncio,datetime as D,heapq,itertools,logging
from types import SimpleNamespace as NS,MethodType
from unittest.mock import patch,Mock
from zoneinfo import ZoneInfo
sys.path.insert(0,sys.argv[1]); logging.disable(50)
import homeassistant.util.dt as dt
import custom_components.scheduler as S
from custom_components.scheduler import const,timer as T
TZ=ZoneInfo('Europe/Warsaw'); dt.set_default_time_zone(TZ)
HOL={D.date(2026,12,d) for d in(22,23,24,25,28,29,30,31)}|{D.date(2027,1,1),D.date(2027,1,6)}
wd=lambda d:d.weekday()<5 and d not in HOL
L=lambda *a:D.datetime(*a,tzinfo=TZ)
class Sim:
    def __init__(s,start,sensor_first,check_date=True):
        s.now=start;s.q=[];s.n=itertools.count();s.first=sensor_first;s.cd=check_date
        s.sensor=None;s.lst={};s.track=[];s.fired=[]
        s.hass=Mock();s.hass.data={};s.hass.states.get=lambda e:s.sensor if e==const.WORKDAY_ENTITY else None
        s.hass.services.has_service=lambda *a:s.cd
        async def call(dom,srv,data,**k):return {const.WORKDAY_ENTITY:{'workday':wd(D.date.fromisoformat(data['check_date']))}}
        s.hass.services.async_call=call
    def at(s,when,fn,central=False):
        e=[when,(0 if s.first else 2) if central else 1,next(s.n),fn,True];heapq.heappush(s.q,e)
        def off():e[4]=False
        return off
    def tp(s,_h,a,when):return s.at(when,lambda:a(when),central=getattr(a,'__name__','')=='async_workday_timer_finished')
    def conn(s,_h,sig,cb):
        s.lst.setdefault(sig,[]).append(cb);return lambda:s.lst[sig].remove(cb)
    def send(s,_h,sig,*a):s.pend.append((sig,a))
    async def drain(s):
        while s.pend:
            sig,a=s.pend.pop(0)
            for cb in list(s.lst.get(sig,[])):
                r=cb(*a)
                if asyncio.iscoroutine(r):await r
    async def set_sensor(s,on):
        old=s.sensor.state if s.sensor else None
        s.sensor=NS(state=on,attributes={'workdays':['mon','tue','wed','thu','fri']})
        if on!=old:
            for cb in list(s.track):await cb(None)
        await s.drain()
    async def run(s,end):
        while s.q and s.q[0][0]<=end:
            e=heapq.heappop(s.q)
            if not e[4]:continue
            s.now=max(s.now,e[0]+D.timedelta(milliseconds=4))
            r=e[3]()
            if asyncio.iscoroutine(r):await r
            await s.drain()
async def scenario(name,slots,start,end,first,cd=True,late_sensor=False,reload_auto=False):
    s=Sim(start,first,cd);s.pend=[]
    def tsc(_h,_e,cb):s.track.append(cb);return lambda:s.track.remove(cb)
    async def noop(self):pass
    with patch.object(S,'async_track_point_in_time',s.tp),patch.object(T,'async_track_point_in_time',s.tp),\
         patch.object(S,'async_track_state_change_event',tsc),patch.object(S,'async_dispatcher_send',s.send),\
         patch.object(T,'async_dispatcher_send',s.send),patch.object(T,'async_dispatcher_connect',s.conn),\
         patch.object(dt,'utcnow',lambda:s.now.astimezone(D.timezone.utc)),patch.object(T.TimerHandler,'async_reload_data',lambda self:None):
        c=NS(hass=s.hass,_workday_tracker=None,_workday_timer=None,_workday_cache_lock=asyncio.Lock(),workday_cache={})
        for m in('async_reset_workday_timer','async_init_workday_sensor','async_update_workday_cache'):
            if hasattr(S.SchedulerCoordinator,m):setattr(c,m,MethodType(getattr(S.SchedulerCoordinator,m),c))
        s.hass.data={const.DOMAIN:{'coordinator':c}}
        st=lambda:'on' if wd(s.now.date()) else 'off'
        if not late_sensor:await s.set_sensor(st())
        hs={}
        for kind in('workday','weekend'):
            h=T.TimerHandler(s.hass,kind);h._weekdays=[kind]
            h._timeslots=[{'start':a,'stop':b} for a,b in zip(slots,slots[1:]+['00:00:00'])];hs[kind]=h
        def fin(k):
            s.fired.append((k,s.now.date(),slots[hs[k].current_slot],s.now))
            s.at(s.now+D.timedelta(seconds=60),hs[k].async_start_timer)
        s.lst.setdefault(const.EVENT_TIMER_FINISHED,[]).append(fin)
        for h in hs.values():await h.async_start_timer()
        await s.drain()
        if late_sensor:await s.set_sensor(st())
        await c.async_init_workday_sensor();await s.drain()
        if reload_auto:
            async def rl():await s.set_sensor('unavailable')
            async def bk():await s.set_sensor(st())
            s.at(start+D.timedelta(seconds=15),rl);s.at(start+D.timedelta(seconds=28),bk)
        d=start.date()+D.timedelta(days=1)
        while d<=end.date():
            async def mid():await s.set_sensor(st())
            s.at(L(d.year,d.month,d.day),mid,central=True);d+=D.timedelta(days=1)
        await s.run(end)
    exp=set();d=start.date()
    while d<=end.date():
        for sl in slots:
            t=L(d.year,d.month,d.day,*map(int,sl.split(':')))
            if start<t<=end:exp.add(('workday' if wd(d) else 'weekend',d,sl))
        d+=D.timedelta(days=1)
    got=[f[:3] for f in s.fired];miss=exp-set(got);extra=set(got)-exp;dup=len(got)-len(set(got))
    ex=' '.join(sorted({f"{x[1]:%d%b}" for x in miss|extra}))
    return f"{name:46s} missed={len(miss):2d} wrong={len(extra):2d} dup={dup}  {ex}"
async def main():
    z=lambda x:[x,'01:00:00','05:30:00','14:00:00']
    a,b=L(2026,12,17,20),L(2027,1,8,23)
    print('=====',sys.argv[1].split('/')[-1])
    for sl in('00:00:00','00:01:00','00:05:00','00:06:00'):
        for f in(True,False):print(await scenario(f"holidays, slot {sl[:5]}, {'sensor' if f else 'timer '} first",z(sl),a,b,f))
    for f in(True,False):print(await scenario(f"custom sensor, no check_date, 00:00, {'sensor' if f else 'timer '} 1st",z('00:00:00'),a,b,f,cd=False))
    r=L(2026,12,30,0,38)
    print(await scenario('restart 30 Dec 00:38 (slot 00:06)',z('00:06:00'),r,L(2026,12,31,23),True,late_sensor=True))
    print(await scenario('same + our reload automation',z('00:06:00'),r,L(2026,12,31,23),True,late_sensor=True,reload_auto=True))
asyncio.run(main())
