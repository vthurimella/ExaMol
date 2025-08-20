# examol/specify.py (Fully Instrumented Version)

"""Tool for defining then deploying an ExaMol application"""
import contextlib
import logging
import os
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Sequence

from colmena.queue import ColmenaQueues, PipeQueues
from colmena.task_server import ParslTaskServer
from colmena.task_server.base import BaseTaskServer
from parsl import Config
from proxystore.store import Store, register_store

from examol.reporting.base import BaseReporter
from examol.simulate.base import BaseSimulator
from examol.solution import SolutionSpecification
from examol.steer.base import MoleculeThinker
from examol.store.db.base import MoleculeStore
from examol.store.db.memory import InMemoryStore
from examol.store.recipes import PropertyRecipe

# --- OPENTELEMETRY IMPORTS ---
# Assumes instrument.py is in the project's PYTHONPATH
from examol.instrument import TracedColmenaQueues, instrument_task
# --- END OPENTELEMETRY IMPORTS ---

logger = logging.getLogger(__name__)


@dataclass
class ExaMolSpecification:
    """Specification for a molecular design application that can set up then start it."""

    # Define the problem
    database: Path | str | MoleculeStore
    recipes: Sequence[PropertyRecipe]
    search_space: list[Path | str]
    simulator: BaseSimulator

    # Define the solution
    solution: SolutionSpecification

    # Define how we create the thinker
    thinker: type[MoleculeThinker] = ...
    thinker_options: dict[str, object] = field(default_factory=dict)
    thinker_workers: int = min(4, os.cpu_count())

    # Define how we communicate to the user
    reporters: list[BaseReporter] = field(default_factory=list)

    # Define the computing resources
    compute_config: Config = ...
    proxystore: Store | dict[str, Store] | None = None
    proxystore_threshold: float | int = 10000
    run_dir: Path | str = ...

    # --- MODIFICATION: Use our traced queue by default ---
    colmena_queue: type[ColmenaQueues] = TracedColmenaQueues

    @contextlib.contextmanager
    def assemble(self) -> tuple[BaseTaskServer, MoleculeThinker, MoleculeStore]:
        """Assemble the Colmena application with tracing enabled."""

        # Setup proxystore (original logic is unchanged)
        if self.proxystore is None:
            proxy_name = None
        elif isinstance(self.proxystore, Store):
            register_store(self.proxystore, exist_ok=True)
            proxy_name = self.proxystore.name
            logger.info(f'Will use {self.proxystore} for all messages')
        elif isinstance(self.proxystore, dict):
            proxy_name = {}
            for name, store in self.proxystore.items():
                register_store(store, exist_ok=True)
                proxy_name[name] = store.name
                logger.info(f'Using {store} for {name} tasks')
        else:
            raise NotImplementedError()

        # Instantiate our traced queue
        queues = self.colmena_queue(
            topics=['inference', 'simulation', 'train'],
            proxystore_threshold=self.proxystore_threshold,
            proxystore_name=proxy_name
        )

        # --- MODIFICATION: Wrap all compute functions with our decorator ---
        learning_functions = [instrument_task(f) for f in self.solution.generate_functions()]
        simulation_functions = [
            instrument_task(self.simulator.optimize_structure),
            instrument_task(self.simulator.compute_energy)
        ]

        # Determine how methods are partitioned to executors (original logic is unchanged)
        exec_names = set(x.label for x in self.compute_config.executors)
        if len(exec_names) == 1:  # Case 1: All on the same executor
            methods = learning_functions + simulation_functions
        elif exec_names == {'learning', 'simulation'}:  # Case 2: Split ML and simulation
            methods = [(x, {'executors': ['learning']}) for x in learning_functions]
            methods += [(x, {'executors': ['simulation']}) for x in simulation_functions]
        else:
            raise NotImplementedError(f'We do not support the executor layout: {",".join(exec_names)}')

        # Create the doer with the now-instrumented methods
        doer = ParslTaskServer(
            queues=queues,
            methods=methods,
            config=self.compute_config,
        )

        # Create the thinker (original logic is unchanged)
        store = self.load_database()
        with store, ProcessPoolExecutor(self.thinker_workers) as pool:
            thinker = self.thinker(
                queues=queues,
                run_dir=self.run_dir,
                recipes=self.recipes,
                search_space=self.search_space,
                solution=self.solution,
                database=store,
                pool=pool,
                **self.thinker_options
            )
            yield doer, thinker, store

    def load_database(self) -> MoleculeStore:
        """Load the starting database"""
        if isinstance(self.database, MoleculeStore):
            return self.database
        else:
            return InMemoryStore(self.database)