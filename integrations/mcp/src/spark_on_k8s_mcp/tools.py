"""Small registry shared by offline and live stdio tools."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from mcp import types

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from pydantic import BaseModel


@dataclass(frozen=True)
class Tool:
    description: str
    output_schema: dict
    invoke: Callable[[dict], Awaitable[BaseModel]]
    slots: tuple[str, ...] = ()
    remote: bool = False
    request_model: type[BaseModel] | None = None
    writes: bool = False

    def definition(self, name: str) -> types.Tool:
        schema = {"type": "object", "properties": {}, "additionalProperties": False}
        if self.slots:
            schema.update(
                properties={"slot": {"type": "string", "enum": list(self.slots)}}, required=["slot"]
            )
        return types.Tool(
            name=name,
            description=self.description,
            inputSchema=self.request_model.model_json_schema() if self.request_model else schema,
            outputSchema=self.output_schema,
            annotations=types.ToolAnnotations(
                readOnlyHint=not self.writes,
                destructiveHint=self.writes,
                idempotentHint=True,
                openWorldHint=self.remote or bool(self.slots),
            ),
        )

    def accepts(self, args: dict) -> bool:
        if self.slots:
            return set(args) == {"slot"} and args["slot"] in self.slots
        if self.request_model:
            try:
                self.request_model.model_validate(args)
            except ValueError:
                return False
            return True
        return not args
