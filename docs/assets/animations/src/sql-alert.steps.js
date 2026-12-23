Anim.run({interval:4200,steps:[
{
"cap": "<b>An alert is a SQL query</b> plus a condition. Here: any failed job runs in the last hour.",
"on": [
"q"
],
"hl": [
"q"
]
},
{
"cap": "<b>Configure</b> the condition, schedule and notification destinations.",
"on": [
"cfg"
],
"hl": [
"cfg"
]
},
{
"cap": "09:00: the query returns 0. The alert stays OK.",
"on": [
"t1"
],
"hl": [
"t1"
]
},
{
"cap": "09:15: two failures. The condition is met, the alert becomes TRIGGERED and notifies.",
"on": [
"t2",
"n1"
],
"text": {
"st": "state: TRIGGERED"
},
"hl": [
"t2",
"n1"
]
},
{
"cap": "09:30: still failing. By default it does not notify again while it stays triggered.",
"on": [
"t3",
"n2"
],
"off": [
"n1"
],
"hl": [
"t3"
]
},
{
"cap": "10:30: back to 0. The alert returns to OK and can send a recovery notice.",
"on": [
"t4",
"n3"
],
"off": [
"n2"
],
"text": {
"st": "state: OK"
},
"hl": [
"t4",
"n3"
]
},
{
"cap": "<b>Pick the right alerting tool</b> for the question: SQL alerts for conditions in data, job notifications for run events.",
"on": [
"al"
],
"hl": [
"al"
]
}
]});
