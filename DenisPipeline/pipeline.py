
from __future__ import annotations
from .module_interface import ModuleInterface
from typing import List, Dict, Any, Set, Type, Callable
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
import networkx as nx


@dataclass
class PipelineResult:

    results: Dict[str, Any]
    passes: int
    execution_time: float
    execution_type: str

    def __str__(self) -> None:

        """
        String representation of the pipeline result. \n
        Pretty prints the result in a human-readable format.
        """

        size: int = 40
        separator: str = "=" * size + "\n"
        ret: str = f"{separator}[i] Pipeline Summary\n{separator}"
        ret += f"-- Execution Type: {self.execution_type}\n"
        ret += f"-- Passes: {self.passes}\n"
        ret += f"-- Execution Time: {self.execution_time:.2f} seconds\n"
        ret += f"{separator}[i] Results:\n{separator}"
        for mod, result in self.results.items(): ret += f"-- {mod}: {result}\n"
        ret += separator[:-1]
        return ret


class Pipeline:
    
    """
    Pipeline for processing data through a series of modules. \n
    This allows for easy parallelization and management of module dependencies.
    """

    def __init__(self, modules: List[ModuleInterface], max_workers: int = 8) -> None:

        """
        Initialize the pipeline with the given modules and maximum workers.
        This uses a directed acyclic graph (DAG) to manage module dependencies.
        """

        module_names: Dict[Type[ModuleInterface], str] = {type(m): m.__class__.__name__ for m in modules}
        self.mn: Callable = lambda m: module_names[type(m)]
        self._modules: Dict[str, ModuleInterface] = {self.mn(m): m for m in modules}
        self._max_workers: int = max_workers

        # construct the graph
        self._graph: nx.DiGraph = self._build_graph(modules)
        self._order: List[str] = list(nx.topological_sort(self._graph))

    def _build_graph(self, modules: List[ModuleInterface]) -> nx.DiGraph:

        """
        Build a directed graph from the module dependencies. \n
        Raises a `ValueError` if a module depends on an unknown module.
        """

        g: nx.DiGraph = nx.DiGraph()

        for m in modules:
            g.add_node(self.mn(m))
            for dep in m.get_dependencies():
                if dep not in g:
                    raise ValueError(f"Unknown dependency {dep} for module {self.mn(m)}")
                g.add_edge(dep, self.mn(m))
        return g

    def _run_serial(self) -> PipelineResult:

        """
        Run the pipeline in serial. This means that each module is executed one after the other.
        Will use the topological order of the modules to ensure that dependencies are resolved.
        """

        context: Dict[str, Any] = {}
        passes: int = 0
        start_time: float = time.perf_counter()

        for name in self._order:
            module = self._modules[name]
            context[name] = module.run(context)
            passes += 1

        return PipelineResult(
            results=context,
            passes=passes,
            execution_time=time.perf_counter() - start_time,
            execution_type="serial"
        )

    def _run_parallel(self) -> PipelineResult:

        """
        Run the pipeline in parallel. This means that multiple modules can be executed at the same time.
        This can significantly speed up processing, especially for I/O-bound tasks.
        """

        context: Dict[str, Any] = {}
        remaining: Set[str] = set(self._order)
        completed: Set[str] = set()
        futures: Dict[Any, str] = {}
        passes: int = 0
        start_time: float = time.perf_counter()

        with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
            while remaining:
                ready: List[str] = [name for name in remaining
                        if all(dep in completed for dep in self._modules[name].get_dependencies())]
                if not ready:
                    raise RuntimeError("Deadlock detected: cycle or missing dependencies")
                passes += 1

                for name in ready:
                    futures[executor.submit(self._modules[name].run, context)] = name
                    remaining.remove(name)

                for fut in as_completed(list(futures.keys())):
                    name: str = futures.pop(fut)
                    context[name] = fut.result()
                    completed.add(name)

        return PipelineResult(
            results=context,
            passes=passes,
            execution_time=time.perf_counter() - start_time,
            execution_type="parallel"
        )

    def run(self, parallel: bool = True) -> PipelineResult:

        """
        Execute the pipeline. \n
        If `parallel` is True, run the pipeline in parallel.
        """

        return self._run_parallel() if parallel else self._run_serial()

