Anim.run({interval:4200,steps:[
{
"cap": "<b>Two processes.</b> Spark executors run in the JVM (or Photon). Python UDF code runs in a separate Python worker next to it.",
"on": [
"j1",
"p1"
],
"hl": [
"j1",
"p1"
]
},
{
"cap": "<b>Row UDF.</b> Each row is serialized, sent to Python, processed alone and sent back. Watch rows cross one by one.",
"on": [
"r1",
"r2",
"r3",
"r4",
"r5"
],
"move": {
"r1": [
230,
0
]
},
"hl": [
"r1"
]
},
{
"cap": "Row after row makes the same trip. For a billion rows, that is a billion round trips of serialization.",
"move": {
"r1": [
230,
0
],
"r2": [
230,
0
],
"r3": [
230,
0
]
}
},
{
"cap": "<b>The hidden costs:</b> serialization, no Catalyst optimization inside the function, and Photon falls back for that part of the plan.",
"move": {
"r1": [
230,
0
],
"r2": [
230,
0
],
"r3": [
230,
0
],
"r4": [
230,
0
],
"r5": [
230,
0
]
},
"on": [
"cost1"
],
"hl": [
"cost1"
]
},
{
"cap": "<b>pandas UDF.</b> Spark sends a whole <b>Arrow batch</b> of columnar data at once.",
"on": [
"j2",
"p2",
"bat"
],
"hl": [
"bat"
]
},
{
"cap": "The function receives a pandas Series and returns one, using vectorized NumPy/pandas operations.",
"move": {
"bat": [
200,
0
]
},
"on": [
"ser",
"cost2"
],
"hl": [
"ser"
]
},
{
"cap": "<b>Rule zero:</b> if a built-in function can do it, use it. Then SQL UDF, then pandas UDF, and a row-at-a-time Python UDF last.",
"on": [
"best"
],
"hl": [
"best"
]
}
]});
