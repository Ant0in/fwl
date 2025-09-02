
from __future__ import annotations
from typing import List, Dict, Any, Optional, Hashable, Type
from abc import ABC, abstractmethod


class ModuleInterface(ABC):

    """
    Module Interface class is an abstract base class for all pipeline modules. \n
    This aims to enable the parallel execution of modules in a pipeline.
    """

    def __init__(self, dependencies: List[Type[ModuleInterface]] = None) -> None:

        # We store the dependencies for parallel execution
        self._dependencies: List[Type[ModuleInterface]] = dependencies or []

    @property
    def name(self) -> str:
        """Return the name of the module."""
        return self.__class__.__name__

    def get_dependencies(self) -> List[Type[ModuleInterface]]:
        """Return the types of the modules that this one depends on."""
        return self._dependencies

    @abstractmethod
    def run(self, context: Optional[Dict[Hashable, Any]] = None) -> Any:

        """
        Execute the module and return its result. \n
        This NEEDS to be implemented by subclasses, with access to the context dictionary (can be None).
        """

        pass

