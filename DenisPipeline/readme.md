# ⚡ DenisPipeline

<!-- pretty badges -->

![Version Badge](https://img.shields.io/badge/Version-1.0.0_alpha-red)
![License Badge](https://img.shields.io/badge/License-MIT-dark_green.svg)
![Language Badge](https://img.shields.io/badge/Language-Python-3776AB.svg)
![School Badge](https://img.shields.io/badge/Team-Denis-yellow)

**DenisPipeline** is a Python framework for running data processing pipelines **serially** or in **parallel**, while respecting the dependencies between modules.
Each module is executed **only once**, even if it is used in multiple places within the pipeline.

---

## 🚀 Features

- **Optimized Parallel Execution**: uses `ThreadPoolExecutor` to run independent modules simultaneously.
- **Automatic Dependency Management**: topological sort ensures the correct execution order.
- **Extensible**: easily create new modules by inheriting from `ModuleInterface`.
- **Serial and Parallel Execution**: you can choose to run the pipeline either sequentially or in parallel.

---

## 💻 Installation

Make sure you have **Python 3.11+** and `pip` installed.  
Install the dependencies using pip:

```bash
pip install -r requirements.txt
```

## 🛠️ Usage Example

```python

from DenisPipeline import Pipeline, ModuleInterface
from typing import Dict, Any
import random

class RandomModule(ModuleInterface):
    def run(self, context: Dict[Any, Any] = None) -> int: return random.randint(1, 100)
class AddModule(ModuleInterface):
    def run(self, context: Dict[Any, Any]) -> int: return context['RandomModule'] + 10
class SubtractModule(ModuleInterface):
    def run(self, context: Dict[Any, Any]) -> int: return context['RandomModule'] - 5
class MultiplyModule(ModuleInterface):
    def run(self, context: Dict[Any, Any]) -> int: return context['AddModule'] * context['SubtractModule']

# create instances
m1 = RandomModule()
m2 = AddModule(dependencies=['RandomModule'])
m3 = SubtractModule(dependencies=['RandomModule'])
m4 = MultiplyModule(dependencies=['AddModule', 'SubtractModule'])

# launch pipleine
pipeline = Pipeline(modules=[m1, m2, m3, m4], max_workers=10)
res = pipeline.run(parallel=True)
print(res)
```

## 📄 License

This project is licensed under the MIT License. See the `LICENSE` file for more details.

## 🙏 Acknowledgements

This project was developed for Team Denis as a python framework for Hackathons.
