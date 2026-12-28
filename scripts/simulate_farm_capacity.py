"""Deterministic capacity model: no network or production data.
Models conservative 10 s gap after a 1.5 s response, 40 background requests/h,
the tested adaptive batch sizer and bounded coalescing. A batch's actual size
cap is a scenario assumption, not a measured live endpoint capacity.
"""
from collections import defaultdict
import heapq
import math
import statistics
from collector.jobs.scaled_refresh import BatchSizer


def scenario(count=300,payload_cap=20,minutes=60,all_urgent=False):
    # 20% need a refresh near readiness (2m), 60% active (5m), 20% idle (10m).
    groups=[(0 if all_urgent or i<count*.2 else 1 if i<count*.8 else 2) for i in range(count)]
    periods=(120,300,600)
    due=[((i*37)%periods[g],g,i) for i,g in enumerate(groups)]
    heapq.heapify(due)
    waiting={}
    sizer=BatchSizer(20,40)
    next_background=0
    bg=0
    farm_calls=0
    partial=0
    age=defaultdict(list)
    last={}
    now=0.0
    peak=0
    finish=minutes*60
    while now < finish:
        while due and due[0][0]<=now:
            t,g,i=heapq.heappop(due)
            waiting.setdefault(i,(t,g))
        peak=max(peak,len(waiting))
        # Reserve one background slot approx every 90 secs.
        if now>=next_background:
            bg+=1;next_background+=90;now+=11.5;continue
        if not waiting:
            now=min(float(due[0][0]) if due else finish,next_background);continue
        order=sorted(waiting,key=lambda i:(-3 if now-waiting[i][0]>=120 else waiting[i][1],waiting[i][0],i))
        oldest=min(t for t,g in waiting.values())
        max_wait=10 if any(g==0 for t,g in waiting.values()) else 25
        if len(waiting)<sizer.target and now-oldest<max_wait:
            now=min(now+max(1,max_wait-(now-oldest)),float(due[0][0]) if due else finish,next_background)
            continue
        selected=order[:sizer.target];returned=selected[:payload_cap]
        sizer.observe(len(selected),len(returned),len(selected)-len(returned))
        partial+=len(selected)-len(returned)
        farm_calls+=1
        now+=11.5
        pressure=len(waiting)
        for i in returned:
            queued,g=waiting.pop(i)
            age[g].append(now-queued)
            if i in last:age[3].append(now-last[i]-periods[g])
            last[i]=now
            # Next observation is scheduled from actual completion, not a
            # backlog-amplifying fixed wall clock.
            period=periods[g] if not g or pressure<40 else (600 if g==1 else 1200) if pressure>=120 else (420 if g==1 else 900)
            heapq.heappush(due,(now+period,g,i))
    def p95(values):
        return round(sorted(values)[math.ceil(.95*len(values))-1],1) if values else None
    result={"farms":count,"payload_cap":payload_cap,"upstream_farm_calls":farm_calls,"background_calls":bg,
            "total_calls":farm_calls+bg,"observed_farms":len(last),"observations":sum(len(age[g]) for g in range(3)),
            "peak_queue":peak,"end_queue":len(waiting),"partial_records":partial,
            "urgent_wait_p95_sec":p95(age[0]),"active_wait_p95_sec":p95(age[1]),"idle_wait_p95_sec":p95(age[2])}
    return result


if __name__=="__main__":
    import json
    for n in (200,300):
        for cap in (20,12):
            r=scenario(n,cap)
            print(json.dumps(r))
            assert r["total_calls"]<=math.ceil(3600/11.5)
            assert r["observed_farms"]==n
    worst=scenario(300,20,all_urgent=True)
    print(json.dumps({"scenario":"all_300_urgent",**worst}))
    assert worst["total_calls"]<=math.ceil(3600/11.5)
