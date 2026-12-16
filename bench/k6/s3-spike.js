import http from 'k6/http';
import { Rate } from 'k6/metrics';
const degraded = new Rate('degraded_decisions');
const invalid = new Rate('invalid_decisions');
const BASE_URL=__ENV.BASE_URL||'http://localhost:8080';const TOKEN=__ENV.TOKEN||'';
export const options={scenarios:{spike:{executor:'ramping-arrival-rate',startRate:500,timeUnit:'1s',stages:[{duration:'1m',target:500},{duration:'30s',target:5000},{duration:'2m',target:500},{duration:'30s',target:5000},{duration:'2m',target:500},{duration:'30s',target:5000},{duration:'2m',target:500}],preAllocatedVUs:200,maxVUs:10000}},thresholds:{http_req_failed:['rate<0.001'], dropped_iterations:['count==0'],
  http_req_duration:['p(99)<50'], degraded_decisions:['rate<0.01'], invalid_decisions:['rate==0']}};
const ALPHABET = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
function ulid(ms) { let ts=''; let v=ms; for(let i=0;i<10;i++){ts=ALPHABET[v%32]+ts;v=Math.floor(v/32);} let rest=''; for(let i=0;i<16;i++){rest+=ALPHABET[Math.floor(Math.random()*32)];} return ts+rest; }
function hex(n){let out='';for(let i=0;i<n;i++)out+='0123456789abcdef'[Math.floor(Math.random()*16)];return out;}
function account(){return 'acct_'+String(Math.floor(Math.random()*1000000)).padStart(6,'0');}
function body(){const now=Date.now();return JSON.stringify({event_id:ulid(now),event_time:new Date(now).toISOString(),txn_type:'P2P_SEND',amount:70000,currency:'RWF',fee:500,sender:{account_id:account(),msisdn_hash:'h_'+hex(32),device_id:'dev_'+String(Math.floor(Math.random()*1000000)).padStart(6,'0')+'_1',sim_serial_hash:'sim_'+hex(32),geo:{lat:-1.95,lon:30.06,cell_id:'KGL-01'},account_age_days:120,kyc_tier:2,balance_before:100000},recipient:{account_id:account(),msisdn_hash:'h_'+hex(32),is_agent:false,first_seen_by_sender:false},channel:'APP',session_id:'p2p-'+hex(8).toUpperCase()});}

export default function(){const response = http.post(`${BASE_URL}/v1/decide`,body(),{headers:{'Content-Type':'application/json',Authorization:`Bearer ${TOKEN}`}});
  let decision;
  try { decision = response.json(); } catch (error) { /* transport failure */ }
  const valid = response.status === 200 && !!decision && ['ALLOW','STEP_UP','HOLD','BLOCK'].includes(decision.decision)
    && typeof decision.degraded === 'boolean';
  invalid.add(!valid);
  if (valid) degraded.add(decision.degraded);
}
