# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False
# cython: optimize.use_switch=True
# cython: optimize.unpack_method_calls=True

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Service Account Node

This is a SQL Query Execution Plan Node.

Performs one service-account statement - CREATE / DROP / COMMENT ON SERVICE
ACCOUNT, ALTER SERVICE ACCOUNT ... ADD FEDERATED CREDENTIAL | DROP CREDENTIAL,
SHOW SERVICE ACCOUNTS, SHOW CREDENTIALS FOR SERVICE ACCOUNT - against the
registered service-accounts capability, and returns its rows.

One operator for all seven, because the engine does the same thing for each:
hand a translated request to the capability and project what comes back onto
the columns `opteryx.managers.service_accounts.RESULT_COLUMNS` fixes. Every
rule about an identity is the capability's; with none registered the intrinsic
one refuses, so an embedded or CLI session reports the statement as needing a
deployment rather than pretending it ran.

A mutation returns rows too - the credential id an ADD minted is how it is
later dropped, and it is not knowable any other way.
"""

from opteryx.models import QueryProperties

# BasePlanNode in scope via _operators.pyx include.


class ServiceAccountNode(BasePlanNode):
    def __init__(self, properties: QueryProperties, step):
        BasePlanNode.__init__(self, properties, step, step.columns, step.pre_update_columns)
        self.operation = step.operation
        self.request = step.request
        # Stashed by the binder: the capability needs the acting identity, and
        # there is no BindingContext here.
        self.execution_context = step.execution_context
        self.seen = False

    @property
    def name(self):  # pragma: no cover
        return "Service Account"

    @property
    def config(self):  # pragma: no cover
        arguments = (self.request or {}).get("arguments") or {}
        account = arguments.get("name")
        return f"{self.operation} {account}" if account else str(self.operation)

    def execute(self, morsel):
        if self.seen:
            yield None
            return

        from draken.draken_native import DrakenType
        from draken.interop.vector_sequence import vector_from_sequence
        from draken.morsels.morsel import Morsel
        from opteryx.managers.service_accounts import active_service_accounts_capability
        from opteryx.managers.service_accounts import perform

        self.seen = True

        columns, rows = perform(
            active_service_accounts_capability(), self.request, self.execution_context
        )

        names = []
        vectors = []
        for name, column_type in columns:
            names.append(name)
            dtype = DrakenType.BOOL if column_type == "BOOLEAN" else DrakenType.VARCHAR
            vectors.append(vector_from_sequence([row[name] for row in rows], dtype=dtype))

        yield Morsel.from_vectors(names, vectors)
