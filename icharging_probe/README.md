# i-charging test

Reads `probe_configuration.json` (the `icharging` telemetry system, same format as `percepta_instance_configuration.json`)
and `environment_files/environments_icharging.json` (its name is the exchange and the installation), sends the
`runtime` request and prints everything that arrives.

From the root of the repository, with the project's environment active:
```
python icharging_probe/probe.py        # until Ctrl+C
python icharging_probe/probe.py 60     # for 60 seconds
```
The password is the one in `probe_configuration.json` (`auth.password`, now a `<password>` placeholder). That file is in the
`.gitignore` of this folder so the password is not committed.
