"""Resolve PydanticAI LLM models from Settings (OpenRouter, Groq, OpenAI)."""

from pydantic_ai.models import Model
from pydantic_ai.models.groq import GroqModel
from pydantic_ai.models.openai import OpenAIChatModel
from pydantic_ai.providers.groq import GroqProvider
from pydantic_ai.providers.openai import OpenAIProvider

from supplier_pipeline.core.config import Settings


def resolve_llm_model(settings: Settings) -> Model | str:
    """Build a PydanticAI model using explicit Settings keys for OpenRouter, Groq, or OpenAI."""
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
    if provider == "groq":
        if not settings.groq_api_key:
            raise ValueError("GROQ_API_KEY is required when LLM_MODEL uses groq:")
        return GroqModel(
            model_name,
            provider=GroqProvider(api_key=settings.groq_api_key),
        )
    if provider == "openai":
        if not settings.openai_api_key:
            raise ValueError("OPENAI_API_KEY is required when LLM_MODEL uses openai:")
        return OpenAIChatModel(
            model_name,
            provider=OpenAIProvider(api_key=settings.openai_api_key),
        )
    return spec

