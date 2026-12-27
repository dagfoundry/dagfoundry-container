"""Shared base contract and primitive types. Never imports handlers or drivers."""

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

Identifier = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_][A-Za-z0-9_.:+-]{0,249}$")]
Column = Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][A-Za-z_0-9]{0,127}$")]
Version = Annotated[int, Field(ge=1, le=1)]
Count = Annotated[int, Field(ge=0)]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
