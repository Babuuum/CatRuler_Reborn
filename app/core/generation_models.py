CREDENTIAL_TEXT_MODEL_KEYS = frozenset({"google_gemini_flash_lite", "gigachat_2"})

TEXT_MODEL_KEYS = (
    "or_gemini",
    "or_mistral",
    "hf_deepseek",
    "hf_llama",
    "hf_qwen",
    "hf_phi",
    "or_gemma4_free",
    "cf_glm_flash",
    "zveno_gemma4",
    "google_gemini_flash_lite",
    "gigachat_2",
)

IMAGE_MODEL_KEYS = (
    "pollen_flux",
    "pollen_flux_realism",
    "pollen_turbo",
    "hf_sd_spaces",
    "cf_flux_klein",
    "cf_flux_schnell",
    "kandinsky_k6",
)

# These routes require an affirmative DB override, including before seed migration.
EXPLICIT_ENABLE_MODEL_KEYS = CREDENTIAL_TEXT_MODEL_KEYS | frozenset(
    {"cf_glm_flash", "zveno_gemma4", "cf_flux_klein", "cf_flux_schnell", "kandinsky_k6"}
)

DEFAULT_TEXT_MODEL_KEY = "or_gemini"
DEFAULT_IMAGE_MODEL_KEY = "pollen_flux"

TEXT_MODEL_LABELS = {
    "google_gemini_flash_lite": "Google Gemini 3.1 Flash-Lite",
    "gigachat_2": "GigaChat-2",
    "cf_glm_flash": "Cloudflare GLM 4.7 Flash",
    "zveno_gemma4": "ZvenoAI Gemma 4 26B A4B (:free)",
    "or_gemma4_free": "OpenRouter Gemma 4 26B A4B (free)",
    "or_gemini": "OpenRouter Gemma",
    "or_mistral": "OpenRouter Mistral",
    "hf_deepseek": "HF DeepSeek",
    "hf_llama": "HF Llama",
    "hf_qwen": "HF Qwen",
    "hf_phi": "HF Phi",
}

IMAGE_MODEL_LABELS = {
    "cf_flux_klein": "Cloudflare FLUX.2 klein 4B",
    "cf_flux_schnell": "Cloudflare FLUX.1 Schnell",
    "kandinsky_k6": "Kandinsky Lab K6 T2I",
    "pollen_flux": "Pollen Flux",
    "pollen_flux_realism": "Pollen Flux Realism",
    "pollen_turbo": "Pollen Turbo",
    "hf_sd_spaces": "HF Stable Diffusion",
}


def is_valid_text_model_key(value: str) -> bool:
    return value in TEXT_MODEL_KEYS


def is_valid_image_model_key(value: str) -> bool:
    return value in IMAGE_MODEL_KEYS


def get_available_model_keys() -> dict[str, list[str]]:
    return {
        "text_model_keys": list(TEXT_MODEL_KEYS),
        "image_model_keys": list(IMAGE_MODEL_KEYS),
    }
