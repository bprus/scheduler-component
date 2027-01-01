"""Next trigger of a workday schedule just before N consecutive days off.

Usage: python dev/long_holiday.py <checkout>
"""
import sys,asyncio,datetime as D,logging
from types import SimpleNamespace as NS
from unittest.mock import Mock,patch
from zoneinfo import ZoneInfo
sys.path.insert(0,sys.argv[1]);logging.disable(50)
import homeassistant.util.dt as dt;TZ=ZoneInfo('Europe/Warsaw');dt.set_default_time_zone(TZ)
from custom_components.scheduler import timer as T,const
days=getattr(const,'WORKDAY_CACHE_DAYS_AFTER',0)
async def main():
    now=D.datetime(2027,7,2,10,tzinfo=TZ); out=[]
    for n in range(10,22):   # n consecutive non-working days, starting tomorrow (Sat 3 Jul)
        off={D.date(2027,7,3)+D.timedelta(days=i) for i in range(n)}
        cache={now.date()+D.timedelta(days=i):now.date()+D.timedelta(days=i) not in off and (now.date()+D.timedelta(days=i)).weekday()<5 for i in range(-1,days+1)}
        h=Mock();h.states.get=lambda e:NS(state='on',attributes={}) if 'workday' in e else None
        h.data={const.DOMAIN:{'coordinator':NS(workday_cache=cache)}}
        with patch.object(dt,'utcnow',lambda:now.astimezone(D.timezone.utc)),patch.object(T.TimerHandler,'async_reload_data',lambda s:None):
            t=T.TimerHandler(h,'x');t._weekdays=['workday'];t._start_date=t._end_date=None
            t._timeslots=[{'start':a,'stop':b} for a,b in(('00:00:00','06:00:00'),('06:00:00','14:00:00'),('14:00:00','00:00:00'))]
            # all of today's slots but the last have passed
            t0=now;r=[]
            for hh in(5,10,20):
                now=now.replace(hour=hh)
                try:x=t.next_timeslot()[1];r.append(f'{x:%d%b}' if x else 'None')
                except IndexError:r.append('IndexError')
            now=t0
        out.append(f"{n} days off: "+' / '.join(r))
    print('\n'.join(out))
asyncio.run(main())
