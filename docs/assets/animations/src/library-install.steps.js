Anim.run({interval:4200,steps:[
{
"cap": "<b>Package shared code</b> as a Python project. Notebooks then import it instead of copying cells around.",
"on": [
"src"
],
"hl": [
"src"
]
},
{
"cap": "<b>The bundle builds a wheel</b> during deploy (an <code>artifacts</code> entry), so every deploy ships the exact code from Git.",
"on": [
"whl",
"b1"
],
"hl": [
"whl"
]
},
{
"cap": "<b>Upload.</b> The wheel goes to the bundle's workspace path or a Unity Catalog volume, where compute can read it.",
"on": [
"up",
"b2"
],
"hl": [
"up"
]
},
{
"cap": "<b>Classic compute</b> installs task libraries when the job cluster starts. Every task that imports the package must list it.",
"on": [
"cl",
"c1"
],
"hl": [
"cl"
]
},
{
"cap": "<b>Serverless</b> has no cluster libraries. You declare dependencies in the task's <b>environment</b> instead.",
"on": [
"sv",
"c2"
],
"hl": [
"sv"
]
},
{
"cap": "<b>Notebook-scoped</b> <code>%pip install</code> affects only that notebook's Python process and restarts it, so run it first.",
"on": [
"nb"
],
"hl": [
"nb"
]
},
{
"cap": "<b>The exam's favourite failures</b> come from these paths. Match the symptom to where the library should have been attached.",
"on": [
"err"
],
"hl": [
"err"
]
}
]});
