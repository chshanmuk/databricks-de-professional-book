Anim.run({interval:4200,steps:[
{
"cap": "<b>Start from raw bronze data.</b> Some rows will break business rules.",
"on": [
"src"
],
"hl": [
"src"
]
},
{
"cap": "<b>Keep the rules in one dictionary</b> so the same rules drive both the clean table and the quarantine table.",
"on": [
"rules"
],
"hl": [
"rules"
]
},
{
"cap": "<b>Flag each row</b> with whether it passes every rule. Here an expectation or a plain column expression both work.",
"on": [
"a1",
"flag"
],
"hl": [
"flag"
]
},
{
"cap": "<b>Route rows.</b> Passing rows go to the clean silver table; failing rows go to a quarantine table, with the reason.",
"on": [
"a2",
"a3",
"good",
"bad"
],
"hl": [
"good",
"bad"
]
},
{
"cap": "<b>Fix and replay.</b> Engineers look at quarantined rows, fix the cause and send the rows back through.",
"on": [
"fix"
],
"hl": [
"fix"
]
},
{
"cap": "<b>The exam angle:</b> pick quarantine when bad rows must be kept and investigated, drop when they can be discarded, fail when bad data must stop the pipeline.",
"on": [
"vs"
],
"hl": [
"vs"
]
}
]});
