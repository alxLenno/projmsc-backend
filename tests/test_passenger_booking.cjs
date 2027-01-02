const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const html = fs.readFileSync(require('node:path').join(__dirname,'../static/index.html'),'utf8');
const request = html.slice(html.indexOf('    async function requestSelectedCab('),html.indexOf('    async function driverAction('));
const render = html.slice(html.indexOf('    function renderPassengerActiveRide('),html.indexOf('    function renderPassengerView('));
function page(fetch) {
 const elements = {};
 const c = {state:{users:[{user_id:'USR-01',name:'Returning passenger',phone:'123'}],drivers:[],trips:[],passenger_trips:[],settings:{}},
   selectedUserId:'USR-01',bookingPending:false,rideMode:'REAL',modeName:m=>m,pickupPt:{lat:1,lon:2,label:'Changed pickup'},dropoffPt:{lat:3,lon:4,label:'Changed destination'},
   estimateLocal:()=>({km:4,fare:280}),fetch,AbortSignal,bookingStatus:(s)=>c.message=s,showToast:()=>{},
   renderPassengerCabsList:()=>{},refreshDashboard:async()=>{},document:{getElementById:id=>elements[id]??=( {style:{},innerHTML:'',textContent:''})}};
 vm.createContext(c);vm.runInContext(render+request,c);c.elements=elements;return c;
}
(async()=>{
 let payload;
 const c=page(async(_,options)=>{payload=JSON.parse(options.body);return {ok:true,json:async()=>({ok:true,trip:{trip_id:'NEW-RIDE',user_id:'USR-01',driver_id:'CAB-01',label:'Changed pickup -> Changed destination',status:'DISPATCHED',est_fare_kes:280}})}});
 await c.requestSelectedCab(null);
 assert.equal(payload.user_id,'USR-01');assert.equal(payload.origin_lat,1);assert.equal(payload.dest_lon,4);
 assert.match(c.elements.activeRideBody.innerHTML,/NEW-RIDE/);assert.match(c.message,/Request sent/);assert.equal(c.bookingPending,false);
 const failed=page(async()=>({ok:false,json:async()=>({error:'No online, available driver'})}));
 await failed.requestSelectedCab(null);assert.match(failed.message,/No online/);assert.equal(failed.bookingPending,false);
 const dropped=page(async()=>{throw new Error('Network unavailable')});
 await dropped.requestSelectedCab(null);assert.match(dropped.message,/Network unavailable/);
 c.state.passenger_trips=[{trip_id:'OTHER',user_id:'USR-02',passenger:'Returning passenger',status:'DISPATCHED'}];
 c.renderPassengerActiveRide();assert.doesNotMatch(c.elements.activeRideBody.innerHTML,/OTHER/);
 let calls=0,release;
 const pending=page(()=>{calls++;return new Promise(resolve=>release=resolve)});
 const first=pending.requestSelectedCab(null);await pending.requestSelectedCab(null);assert.equal(calls,1);
 release({ok:false,json:async()=>({error:'Unavailable'})});await first;
 console.log('Passenger UI: returning passenger booking, changed route, visible new ride, error messages, profile isolation, and double-click protection passed');
})().catch(error=>{console.error(error);process.exitCode=1});
