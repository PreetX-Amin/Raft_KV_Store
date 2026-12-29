# Building and running

The project is intended to be built and run on Linux. See the repository
README for the required system packages and Python dependencies.

From the repository root, build the project:

```sh
python3 waf configure build -d
```

Run a local trial using the sample configuration:

```sh
python3 run.py -f config/sample.yml
```
