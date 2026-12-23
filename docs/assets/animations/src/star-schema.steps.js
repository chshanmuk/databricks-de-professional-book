Anim.run({interval:4200,steps:[
{
"cap": "<b>The fact table</b> records events (sales) as numbers plus keys to the dimensions.",
"on": [
"f"
],
"hl": [
"f"
]
},
{
"cap": "<b>Dimensions</b> describe the who, what, where and when.",
"on": [
"dd",
"dp",
"l1",
"l2"
],
"hl": [
"dd",
"dp"
]
},
{
"cap": "<b>An SCD Type 2 dimension</b> keeps history, so a sale joins to the store's attributes as they were at the time.",
"on": [
"ds",
"l3"
],
"hl": [
"ds"
]
},
{
"cap": "<b>Shapes differ</b>: long and narrow facts, short and wide dimensions.",
"on": [
"dc"
],
"hl": [
"dc"
]
},
{
"cap": "<b>Keys and constraints.</b> Primary and foreign keys are informational in Databricks. With RELY, the optimizer can skip joins it can prove unnecessary.",
"on": [
"pk"
],
"hl": [
"pk"
]
},
{
"cap": "<b>Physical layout</b>: cluster the big fact on the columns queries filter by; let identity columns produce surrogate keys.",
"on": [
"lay"
],
"hl": [
"lay"
]
}
]});
