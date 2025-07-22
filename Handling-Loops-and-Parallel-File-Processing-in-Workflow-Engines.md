# Handling Loops and Parallel File Processing in Workflow Engines

This page outlines how different workflow orchestration tools handle loops, parallel file processing, and partitioned execution.

---

## Dask

Dask supports automatic parallelism when reading from glob paths like `*.csv`, where each file is treated as a partition.

### Example: Reading Multiple Files
```python
import dask.dataframe as dd

df = dd.read_csv('data/*.csv')
```

### Example using delayed for custom workflows
```python
@dask.delayed
def read_file(filename):
    return pd.read_csv(filename)

@dask.delayed
def compute_sum(df):
    return df.groupby("Origin").DepDelay.sum()

@dask.delayed
def compute_count(df):
    return df.groupby("Origin").DepDelay.count()

sums = []
counts = []

for fn in filenames:
    df = read_file(fn)
    sums.append(compute_sum(df))
    counts.append(compute_count(df))

total_delays = dask.delayed(sum)(sums)
n_flights = dask.delayed(sum)(counts)
mean = total_delays / n_flights

mean_result = mean.compute()
```

### Triggering Execution
```python
from dask import delayed, compute

files = ["file1.csv", "file2.csv", "file3.csv"]

@delayed
def read_file(fn): ...
@delayed
def process_data(df): ...

results = [process_data(read_file(f)) for f in files]
compute(*results)
```

---

## Kubeflow Pipelines
**dsl.ParallelFor** context manager allows parallel execution of tasks over a static set of items

Takes three args:
- `items` - static set of items to loop over
- `name` - optional: name of the loop context
- `parallelism` - optional: maximum number of concurrent iterations while executing the group

**dsl.Collected** with `dsl.ParallelFor` to gather outputs from a parallel loop of tasks

```python
from kfp import dsl
from kfp.dsl import Model, Input

#def score_model(model: Model) -> float:
#    return ...

#@dsl.component
#def train_model(epochs: int) -> Model:
#    ...

@dsl.component
def max_accuracy(models: Input[List[Model]]) -> float:
    return max(score_model(model) for model in models)

@dsl.pipeline
def my_pipeline():
    
    # Train a model for 1, 5, 10, and 25 epochs
    with dsl.ParallelFor(
        items=[1, 5, 10, 25],
    ) as epochs:
        train_model_task = train_model(epochs=epochs)
        
    # Find the model with the highest accuracy
    max_accuracy(
        models=dsl.Collected(train_model_task.outputs['model'])
    )
```

### Conceptual File Processing Pipeline
```python
@dsl.component
def preprocess(file_path: str) -> str:
    # Return path to preprocessed file
    ...

@dsl.component
def run_model(preprocessed_path: str) -> str:
    # Return path to result file
    ...

@dsl.pipeline
def process_files_pipeline(file_paths: list[str]):
    with dsl.ParallelFor(items=file_paths) as file:
        preprocessed = preprocess(file_path=file)
        result = run_model(preprocessed_path=preprocessed.output)
        # Optionally: save to GCS/S3/folder via another task
```

---

## Apache Airflow
Handles loops via Dynamic Task Mapping

Dynamic Task Mapping allows a way for a workflow to create a number of tasks at runtime based upon current data, rather than the DAG author having to know in advance how many tasks would be needed.

This is similar to defining your tasks in a for loop, but instead of having the DAG file fetch the data and do that itself, the scheduler can do this based on the output of a previous task. Right before a mapped task is executed the scheduler will create _n_ copies of the task, one for each input.

Static loop is not recommended makes DAGs heavy and slow to load

```python
@task
def list_files():
    return ["file1", "file2", "file3"]

@task
def process(file_name: str):
    return f"processed {file_name}"

files = list_files()
processed = process.expand(file_name=files)
```

```python
from airflow.decorators import dag, task
from airflow.utils.dates import days_ago
from pathlib import Path
import pandas as pd

@task
def list_input_files(input_dir: str) -> list[str]:
    return [str(p) for p in Path(input_dir).glob("*.csv")]

@task
def process_file(input_path: str, output_dir: str):
    df = pd.read_csv(input_path)
    df["processed"] = df["value"] * 2

    output_path = Path(output_dir) / Path(input_path).name
    df.to_csv(output_path, index=False)
    return str(output_path)

@dag(start_date=days_ago(1), schedule_interval=None, catchup=False)
def simple_csv_pipeline():
    input_dir = "/data/input"
    output_dir = "/data/output"

    input_files = list_input_files(input_dir)
    process_file.expand(input_path=input_files, output_dir=[output_dir]*len(input_files))

dag = simple_csv_pipeline()
```

---

## CWL
Doesn't have traditional loops but supports scattering
```yaml
inputs:
  input_files:
    type: File[]
outputs:
  results:
    type: File[]
    outputSource: process_files/output

steps:
  process_files:
    run: process_single_file.cwl
    in:
      input_file: input_files
    out: [output]
    scatter: input_file
    scatterMethod: dotproduct
```

---

## Argo
Uses withItems in the yaml
```yaml
apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  generateName: loops-maps-
spec:
  entrypoint: loop-map-example
  templates:
    - name: loop-map-example  # parameter specifies the list to iterate over
      steps:
        - - name: test-linux
            template: cat-os-release
            arguments:
              parameters:
                - name: image
                  value: "{{item.image}}"
                - name: tag
                  value: "{{item.tag}}"
            withItems:
              - { image: 'debian', tag: '9.1' }       # item set 1
              - { image: 'debian', tag: '8.9' }       # item set 2
              - { image: 'alpine', tag: '3.6' }       # item set 3
              - { image: 'ubuntu', tag: '17.10' }     # item set 4
              - "{{inputs.parameters.item-list}}" # can provide a param instead

    - name: cat-os-release
      inputs:
        parameters:
          - name: image
          - name: tag
      container:
        image: "{{inputs.parameters.image}}:{{inputs.parameters.tag}}"
        command: [cat]
        args: [/etc/os-release]
```

---

## Snakemake
```python
rule complex_conversion:
    input:
        "{dataset}/inputfile"
    output:
        "{dataset}/file.{group}.txt"
    wildcard_constraints:
        dataset="\d+"
    shell:
        "somecommand --group {wildcards.group}  < {input}  > {output}"
```

---

## Nextflow
```python
#!/usr/bin/env nextflow

params.input_dir = "./data"
params.output_dir = "./results"

process process_file {
    input:
    path file

    output:
    path "${file.simpleName}.out"

    script:
    """
    echo Processing $file > ${file.simpleName}.out
    """
}

workflow {
    Channel
        .fromPath("${params.input_dir}/*.txt")
        .set { input_files }

    process_file(input_files)
    
    input_files.view { "Input file: $it" }
}
```

