"""Resolve PydanticAI LLM models from Settings (OpenRouter only)."""

from pydantic_ai.models import Model
from pydantic_ai.models.openai import OpenAIChatModel
from pydantic_ai.providers.openai import OpenAIProvider

from supplier_pipeline.core.config import Settings


def resolve_llm_model(settings: Settings) -> Model | str:
    """Build a PydanticAI OpenRouter model using OPENROUTER_API_KEY."""
    spec = settings.llm_model.strip()
    if ":" not in spec:
        return spec

    provider_name, model_name = spec.split(":", 1)
    provider = provider_name.lower()

    if provider == "openrouter":
        if not settings.openrouter_api_key:
            raise ValueError("OPENROUTER_API_KEY is required when LLM_MODEL uses openrouter:")
        return OpenAIChatModel(
            model_name,
            provider=OpenAIProvider(
                base_url="https://openrouter.ai/api/v1",
                api_key=settings.openrouter_api_key,
            ),
        )
    raise ValueError(f"Unsupported LLM provider '{provider}'. Only 'openrouter:' is supported.")
