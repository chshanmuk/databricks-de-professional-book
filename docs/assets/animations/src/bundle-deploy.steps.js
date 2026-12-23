Anim.run({interval:4200,steps:[
{
"cap": "<b>A bundle is a folder</b> with <code>databricks.yml</code> at the root. Code, job and pipeline definitions, and tests live together in Git.",
"on": [
"proj"
],
"hl": [
"proj"
]
},
{
"cap": "<b>Targets</b> describe where it goes. <code>dev</code> is the default and uses development mode; <code>prod</code> uses production mode and runs as a service principal.",
"on": [
"yml"
],
"hl": [
"yml"
]
},
{
"cap": "<b>validate</b> merges the top-level settings with the target's overrides, fills in variables and checks the schema. Nothing is deployed.",
"on": [
"cV",
"merge"
],
"hl": [
"cV",
"merge"
]
},
{
"cap": "<b>deploy</b> builds artifacts (such as a wheel), uploads files to the bundle root and creates or updates the job. Development mode prefixes names with <code>[dev &lt;you&gt;]</code> and pauses schedules so two people never collide.",
"on": [
"cD",
"ws"
],
"hl": [
"cD",
"ws"
]
},
{
"cap": "<b>run</b> starts a deployed job or pipeline by its resource key and streams the run's progress back to your terminal.",
"on": [
"cR",
"run"
],
"hl": [
"cR",
"run"
]
},
{
"cap": "<b>Same code, prod target.</b> No name prefix, schedules stay active, and <code>run_as</code> makes the job run as a service principal, not as whoever deployed it.",
"on": [
"cP",
"prod"
],
"hl": [
"cP",
"prod"
]
},
{
"cap": "<b>destroy</b> removes what the bundle deployed for that target, using the deployment state it keeps in the workspace.",
"on": [
"cX",
"gone"
],
"hl": [
"cX",
"gone"
]
}
]});
