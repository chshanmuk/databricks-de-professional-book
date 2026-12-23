Anim.run({interval:4200,steps:[
{
"cap": "<b>A developer opens a pull request</b> with code and bundle changes.",
"on": [
"pr"
],
"hl": [
"pr"
]
},
{
"cap": "<b>CI runs checks</b>: unit tests, bundle validation, then a deploy to a staging target with integration tests.",
"on": [
"ci",
"c1",
"c2",
"c3",
"a1"
],
"hl": [
"ci"
]
},
{
"cap": "<b>CI authenticates as a service principal.</b> With OAuth workload identity federation there is no long-lived token to leak.",
"on": [
"auth"
],
"hl": [
"auth"
]
},
{
"cap": "<b>After merge</b>, CD deploys the same bundle to the production target.",
"on": [
"mg",
"cd",
"d1",
"d2",
"a2"
],
"hl": [
"cd"
]
},
{
"cap": "<b>Production runs as the service principal</b>; people can view runs but not change the job by hand.",
"on": [
"ws",
"a3"
],
"hl": [
"ws"
]
},
{
"cap": "<b>Git folders</b> are for development; bundles are the deployment unit.",
"on": [
"git"
],
"hl": [
"git"
]
}
]});
