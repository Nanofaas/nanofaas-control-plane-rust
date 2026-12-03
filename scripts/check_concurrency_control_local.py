#!/usr/bin/env python3
"""Independent actual-process controller checks; expected behavior from pinned Java/D21/D22."""
import argparse
import json
from pathlib import Path
import sys
import tempfile
import time
sys.path.insert(0, str(Path('scripts').resolve()))
from check_async_queue_local import request, server, upstream, until, drained, enqueue, terminal
from check_application_counters_local import args_for
from check_function_timers_local import scrape, series
from check_outcome_counters_local import callback

MODES=('FIXED','STATIC_PER_POD','ADAPTIVE_PER_POD','BUDGETED','SOJOURN')
POLL='--nanofaas.concurrency-control.poll-interval-ms=50'

def register(api, control, name='work', port=1, concurrency=4, queue=16):
    body={'name':name,'image':'unused','executionMode':'EXTERNAL',
          'endpointUrl':f'http://127.0.0.1:{port}/','concurrency':concurrency,
          'queueSize':queue,'maxRetries':0,'timeoutMs':30000,
          'scalingConfig':{'concurrencyControl':control}}
    status,_,answer=request(api,'POST','/v1/functions',body)
    assert status==201,(status,answer)
    return answer

def patch(api,control,concurrency=None):
    body={'concurrencyControl':control}
    if concurrency is not None:body['concurrency']=concurrency
    status,_,answer=request(api,'PATCH','/v1/functions/work',body)
    assert status==200,(status,answer)
    return answer

def decision(management,mode,target,effective,name='work'):
    def observed():
        raw=scrape(management)
        if 'function_concurrency_controller_mode{' not in raw:return False
        try:
            flags=[series(raw,'function_concurrency_controller_mode',function=name,mode=m) for m in MODES]
            return raw if (flags==[int(m==mode) for m in MODES]
                and series(raw,'function_target_inflight_per_pod',function=name)==target
                and series(raw,'function_effective_concurrency',function=name)==effective) else False
        except AssertionError:return False
    return until(observed)

def fixed_static_adaptive(binary,root,composition):
    with server(binary,root,extra_args=(*args_for(composition),POLL)) as(api,m,_):
        register(api,{'mode':'FIXED'})
        decision(m,'FIXED',0,4)
        patch(api,{'mode':'STATIC_PER_POD'})
        decision(m,'STATIC_PER_POD',0,1)
        patch(api,{'mode':'STATIC_PER_POD','targetInFlightPerPod':2})
        decision(m,'STATIC_PER_POD',2,2)
        patch(api,{'mode':'ADAPTIVE_PER_POD','targetInFlightPerPod':3})
        decision(m,'ADAPTIVE_PER_POD',3,3)
        patch(api,{'mode':'FIXED'})
        decision(m,'FIXED',0,4)
        patch(api,{'mode':'ADAPTIVE_PER_POD','targetInFlightPerPod':1})
        decision(m,'ADAPTIVE_PER_POD',3,3) # inactive state survives; initial is not a reset
        patch(api,{'mode':'ADAPTIVE_PER_POD','maxTargetInFlightPerPod':2})
        decision(m,'ADAPTIVE_PER_POD',2,2)
    return {'modes':3,'inactive_state_retained':True,'bounds_patch':True}

def approved_bounds(binary,root,composition,mode,maximum):
    with server(binary,root,extra_args=(*args_for(composition),POLL)) as(api,m,_):
        control={'mode':mode,'minTargetInFlightPerPod':10}
        if maximum is not None:control['maxTargetInFlightPerPod']=maximum
        register(api,control)
        decision(m,mode,4,4)
        status,_,body=request(api,'GET','/v1/functions/work')
        assert status==200 and body['scalingConfig']['concurrencyControl']['minTargetInFlightPerPod']==10,body
        patch(api,control,2)
        decision(m,mode,2,2)
    return {'mode':mode,'max':maximum,'D22':True,'saved_minimum':10}

def omitted_mode(binary,root,composition):
    with server(binary,root,extra_args=(*args_for(composition),POLL)) as(api,m,_):
        register(api,{'mode':None,'targetInFlightPerPod':2})
        register(api,{'mode':'STATIC_PER_POD','targetInFlightPerPod':2},name='zzz')
        decision(m,'FIXED',0,4)
        decision(m,'STATIC_PER_POD',2,2,name='zzz')
        _,_,body=request(api,'GET','/v1/functions/work')
        assert body['scalingConfig']['concurrencyControl']['mode'] is None,body
    return {'D21':True,'following_function_updated':True,'saved_mode':None}

def floors_over_budget(binary,root,composition):
    with server(binary,root,extra_args=(*args_for(composition),POLL,'--nanofaas.concurrency-control.total-budget=1')) as(api,m,_):
        for name in ('work','second'):
            register(api,{'mode':'BUDGETED','minTargetInFlightPerPod':2},name=name)
        for name in ('work','second'):decision(m,'BUDGETED',2,2,name=name)
    return {'budget':1,'aggregate_floors':4,'no_new_global_cap':True}

def held_capacity(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=(*args_for(composition),POLL)) as(api,m,_):
        register(api,{'mode':'STATIC_PER_POD','targetInFlightPerPod':1},port=port)
        decision(m,'STATIC_PER_POD',1,1)
        ids=[enqueue(api,i) for i in range(3)]
        assert entered.wait(5)
        time.sleep(.15)
        assert count[0]==1,count
        patch(api,{'mode':'STATIC_PER_POD','targetInFlightPerPod':3})
        decision(m,'STATIC_PER_POD',3,3)
        until(lambda:count[0]==3)
        patch(api,{'mode':'STATIC_PER_POD','targetInFlightPerPod':1})
        decision(m,'STATIC_PER_POD',1,1)
        fourth=enqueue(api,4)
        time.sleep(.15)
        assert count[0]==3,count # lowered cap does not cancel leases or start fourth
        release.set()
        for identifier in (*ids,fourth):until(lambda i=identifier:terminal(api,i))
        until(lambda:drained(m))
        assert count[0]==4,count
        raw=scrape(m)
        assert series(raw,'function_latency_ms_seconds_count',function='work')==4
        assert series(raw,'function_e2e_latency_ms_seconds_count',function='work')==4
    return {'wake_after_increase':True,'held_transports_survive_decrease':True,'service_and_e2e_samples':4}

def adaptive_real_timer(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=(*args_for(composition),POLL)) as(api,m,_):
        register(api,{'mode':'ADAPTIVE_PER_POD','targetInFlightPerPod':1,
                      'upscaleCooldownMs':0,'downscaleCooldownMs':0},port=port)
        decision(m,'ADAPTIVE_PER_POD',1,1)
        identifier=enqueue(api,'actual-service-sample')
        assert entered.wait(5)
        time.sleep(.08)
        release.set()
        until(lambda:terminal(api,identifier))
        decision(m,'ADAPTIVE_PER_POD',2,2)
        until(lambda:drained(m))
        raw=scrape(m)
        assert series(raw,'function_latency_ms_seconds_count',function='work')==1
        assert series(raw,'function_latency_ms_seconds_sum',function='work')>0
    return {'actual_service_sample_caused_growth':True,'target_before':1,'target_after':2}

def sojourn_real_pressure(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=(*args_for(composition),POLL)) as(api,m,_):
        register(api,{'mode':'SOJOURN'},port=port,queue=10)
        decision(m,'SOJOURN',1,1)
        ids=[enqueue(api,0)]
        assert entered.wait(5)
        until(lambda:series(scrape(m),'function_queue_depth',function='work')==0)
        ids.extend(enqueue(api,i) for i in range(1,11))
        decision(m,'SOJOURN',4,4)
        until(lambda:count[0]==4)
        raw=scrape(m)
        assert series(raw,'function_latency_ms_seconds_count',function='work')==0
        release.set()
        for identifier in ids:until(lambda i=identifier:terminal(api,i))
        until(lambda:drained(m))
        decision(m,'SOJOURN',1,1)
        raw=scrape(m)
        assert series(raw,'function_e2e_latency_ms_seconds_count',function='work')==11
    return {'pressure_growth_without_completions':True,'drained_calls':11,'idle_returns_to_floor':True}

def generation_reset(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=(*args_for(composition),POLL)) as(api,m,_):
        control={'mode':'ADAPTIVE_PER_POD','targetInFlightPerPod':1,'upscaleCooldownMs':0}
        register(api,control,port=port)
        decision(m,'ADAPTIVE_PER_POD',1,1)
        identifier=enqueue(api,'old-generation')
        assert entered.wait(5)
        time.sleep(.08)
        release.set()
        until(lambda:terminal(api,identifier))
        decision(m,'ADAPTIVE_PER_POD',2,2)
        until(lambda:drained(m))
        status,_,body=request(api,'DELETE','/v1/functions/work')
        assert status==204,(status,body)
        raw=scrape(m)
        assert not any(line.startswith('function_concurrency_controller_mode{') for line in raw.splitlines())
        register(api,control,port=port)
        decision(m,'ADAPTIVE_PER_POD',1,1)
        raw=scrape(m)
        assert series(raw,'function_latency_ms_seconds_count',function='work')==0
    return {'old_learned_target':2,'replacement_initial_target':1,'replacement_timer_count':0}

def fallback_property_scope(binary,root,composition):
    with server(binary,root,extra_args=(*args_for(composition),POLL,
             '--nanofaas.concurrency-control.default-target-in-flight-per-pod=7')) as(api,m,_):
        register(api,{'mode':'STATIC_PER_POD'})
        decision(m,'STATIC_PER_POD',0,1)
        patch(api,{'mode':'ADAPTIVE_PER_POD'})
        decision(m,'ADAPTIVE_PER_POD',2,2)
    return {'configured_fallback':7,'static_missing_target':1,'adaptive_initial':2}

def large_delayed_first_tick(binary,root,composition):
    with server(binary,root,extra_args=(*args_for(composition),
             '--nanofaas.concurrency-control.poll-interval-ms=9223372036854775807')) as(api,m,_):
        register(api,{'mode':'STATIC_PER_POD','targetInFlightPerPod':1})
        time.sleep(.15)
        raw=scrape(m)
        assert 'function_concurrency_controller_mode' not in raw
        assert series(raw,'function_effective_concurrency',function='work')==4
        assert 'panicked' not in (root/'server.log').read_text()
    return {'long_max_interval_accepted':True,'no_immediate_tick_or_panic':True}

def callback_physical_observation(binary,root,composition):
    with upstream() as(port,release,entered,count),server(binary,root,extra_args=(*args_for(composition),POLL)) as(api,m,_):
        register(api,{'mode':'STATIC_PER_POD','targetInFlightPerPod':3},port=port)
        decision(m,'STATIC_PER_POD',3,3)
        ids=[enqueue(api,i) for i in range(3)]
        until(lambda:count[0]==3)
        for identifier in ids:callback(api,identifier)
        for identifier in ids:until(lambda i=identifier:terminal(api,i))
        patch(api,{'mode':'SOJOURN'})
        decision(m,'SOJOURN',3,3)
        time.sleep(.15)
        decision(m,'SOJOURN',3,3)
        release.set()
        until(lambda:drained(m))
        decision(m,'SOJOURN',1,1)
    return {'settled_callbacks':3,'held_physical_inflight':3,'after_transport_drain':1}

def basic_filter(binary,root,composition):
    with server(binary,root,extra_args=(*args_for(composition),POLL,'--metrics-profile','basic')) as(api,m,_):
        register(api,{'mode':'FIXED'})
        time.sleep(.2)
        raw=scrape(m)
        assert 'function_target_inflight_per_pod' not in raw
        assert 'function_concurrency_controller_mode' not in raw
    return {'profile':'basic','controller_gauges_absent':True}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',type=Path,required=True)
    p.add_argument('--composition',choices=('async','sync','both'),required=True)
    p.add_argument('--case')
    args=p.parse_args();binary=args.binary.resolve()
    cases={'modes_and_inactive_state':fixed_static_adaptive,'D21':omitted_mode,
           'floors_over_budget':floors_over_budget,'held_capacity':held_capacity,'basic_filter':basic_filter,
           'adaptive_real_timer':adaptive_real_timer,'sojourn_real_pressure':sojourn_real_pressure,
           'generation_reset':generation_reset,'fallback_property_scope':fallback_property_scope,
           'large_delayed_first_tick':large_delayed_first_tick,
           'callback_physical_observation':callback_physical_observation}
    for mode in ('BUDGETED','SOJOURN'):
        for maximum in (None,6):
            cases[f'D22_{mode}_{maximum}']=lambda b,r,c,mode=mode,maximum=maximum:approved_bounds(b,r,c,mode,maximum)
    if args.case:cases={args.case:cases[args.case]}
    report={}
    for name,run in cases.items():
        with tempfile.TemporaryDirectory(prefix='nanofaas-governor-root-') as tmp:
            report[name]=run(binary,Path(tmp),args.composition)
    print(json.dumps({'composition':args.composition,'checks':report},indent=2))
if __name__=='__main__':main()
