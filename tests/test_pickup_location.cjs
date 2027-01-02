const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const html=fs.readFileSync(require('node:path').join(__dirname,'../static/index.html'),'utf8');
const helpers=html.slice(html.indexOf('    function modeName('),html.indexOf('    function bookingStatus('));
function page(){
 const elements={};let success,error,options;
 const context={state:{drivers:[{driver_id:'CAB-01',is_hardware_terminal:1,online:1,drive_mode:'SIM',location_valid:1,lat:-1.27,lon:36.8}]},
   rideMode:'REAL',rideModeChosen:false,selectedCabId:'',pickupRevision:0,locationRequest:0,pickupPt:{lat:0,lon:0},passMap:null,
   navigator:{geolocation:{getCurrentPosition:(s,e,o)=>{success=s;error=e;options=o;}}},
   document:{getElementById:id=>elements[id]??=( {disabled:false,textContent:'',value:'',options:[{value:'__custom__'}]})},
   bookingStatus:s=>context.message=s,renderPassengerView:()=>{},Date,console};
 vm.createContext(context);vm.runInContext(helpers,context);
 return {c:context,e:elements,success:p=>success(p),error:e=>error(e),options:()=>options};
}
let p=page();p.c.renderRideMode();assert.equal(p.c.rideMode,'SIM');
p.c.changeRideMode('REAL');p.c.renderRideMode();assert.equal(p.c.rideMode,'REAL');assert.equal(p.e.useCabLocationButton.disabled,true);
p=page();p.c.useMyLocation();assert.equal(p.options().maximumAge,0);assert.equal(p.e.useMyLocationButton.disabled,true);
p.success({coords:{latitude:-1.28,longitude:36.82,accuracy:12},timestamp:Date.now()});assert.equal(p.c.pickupPt.source,'browser');assert.equal(p.c.pickupPt.lat,-1.28);assert.match(p.e.pickupLocationStatus.textContent,/12 m/);assert.equal(p.e.useMyLocationButton.disabled,false);
p=page();p.c.useMyLocation();p.error({code:1});assert.match(p.e.pickupLocationStatus.textContent,/denied/);assert.equal(p.c.pickupPt.lat,0);
p=page();p.c.useMyLocation();p.c.pickupRevision++;p.success({coords:{latitude:9,longitude:9},timestamp:Date.now()});assert.equal(p.c.pickupPt.lat,0);
p=page();p.c.useMyLocation();p.success({coords:{latitude:9,longitude:9},timestamp:Date.now()-60000});assert.equal(p.c.pickupPt.lat,0);assert.match(p.e.pickupLocationStatus.textContent,/fresh/);
p=page();p.c.renderRideMode();p.c.useCabLocation();assert.equal(p.c.pickupPt.source,'cab');assert.match(p.c.pickupPt.label,/Simulated/);
p=page();p.c.state.drivers[0].online=0;p.c.useCabLocation();assert.equal(p.c.pickupPt.lat,0);
console.log('Pickup and mode UI: terminal mode, explicit choice, fresh location, denied/stale callbacks, and cab location passed');
