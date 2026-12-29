# Project README

## Overview

This project provides a command-line interface (CLI) for managing various domain-specific operations. The core functionalities are dynamically loaded from modules in the `src/domains` directory. The CLI allows users to run different commands based on the modules available.

The project also includes tools to facilitate debugging using VS Code, making it easy to develop, debug, and extend the CLI functionalities.

## Summary System

PyToolkit includes a centralized summary system that emits standardized JSON summaries for command outputs. Domain-specific managers encapsulate summary generation to avoid duplication and ensure consistency, while preserving backward compatibility of metric formats and output paths.

- JIRA: `domains.syngenta.jira.summary.jira_summary_manager.JiraSummaryManager`
- Datadog: `domains.syngenta.datadog.summary.datadog_summary_manager.DatadogSummaryManager`

Commands delegate summary emission to these managers (e.g., via `emit_summary_compatible`), keeping Markdown rendering and printing logic within the command.

## Project Structure

Here is a brief description of the main components in this project:

```
project-root/
├── README.md                # Project documentation
├── src/
│   ├── main.py              # Main entry point for the CLI
│   ├── domains/             # Domain modules, loaded dynamically by the CLI
│   │   ├── circleci/
│   │   ├── github/
│   │   ├── linearb/
│   │   ├── personal_communication/
│   │   ├── personal_finance/
│   │   ├── report/
│   │   └── syngenta/        # ag_operations, aws, catalog, datadog, jira, sonarqube, team_assessment
│   └── utils/               # Shared utilities (command, cache, data, llm, logging, ...)
├── docs/
│   └── INSTALLATION.md      # Detailed installation options
└── .vscode/
    └── launch.json          # Local VS Code launch configurations (not versioned)
```

## Setup and Installation

To set up the project, follow these steps:

1. **Clone the Repository**:

   ```sh
   git clone <repository-url>
   cd project-root
   ```

2. **Install Dependencies**:
   Make sure to have Python 3.13 installed. PyToolkit supports modular dependency installation:

   ```sh
   # Core installation (recommended for CI/production)
   pip install -e .

   # With ML/NLP features (similarity, classification)
   pip install -e ".[ml]"

   # With LLM providers (OpenAI, Gemini, Portkey, Zai)
   pip install -e ".[llm]"

   # Full development setup
   pip install -e ".[ml,llm,dev]"
   ```

   > **Note**: `requirements.txt` is deprecated. Use `pyproject.toml` extras instead.

3. **Environment Configuration**:
   Each domain reads its own `.env` file from its folder. For example, `src/domains/syngenta/ag_operations/.env` holds the AWS credentials and DynamoDB table names.

   Example:

   ```
   SOURCE_AWS_ACCESS_KEY_ID=your_source_key
   SOURCE_AWS_SECRET_ACCESS_KEY=your_source_secret
   SOURCE_AWS_SESSION_TOKEN=your_source_session_token
   SOURCE_AWS_REGION=your_source_region
   TARGET_ENDPOINT_URL=your_target_endpoint
   TARGET_AWS_REGION=your_target_region
   AGRO_OPERATIONS_TABLE=your_table_name
   REVERSED_KEYS_TABLE=your_reversed_keys_table
   PRODUCT_TYPE_TABLE=your_product_table
   SUMMARIZED_AGRO_OP_TABLE=your_summarized_table
   ```

### Optional Dependencies

Some features require additional dependencies. If you see an error like:
```
OptionalDependencyError: Optional dependency 'sklearn' is not installed.

Install with: pip install -e '.[ml]'
```

Install the required extras:
- `[ml]` - scikit-learn, scipy, sentence-transformers, torch
- `[llm]` - portkey-ai, openai, google-genai, zai-sdk
- `[dev]` - pytest, ruff, and other development tools

See [docs/INSTALLATION.md](docs/INSTALLATION.md) for detailed installation options.

## Running the CLI

The main entry point for the CLI is `src/main.py`. You can explore the available domains and commands using the help option:

```sh
python src/main.py --help
```

To run a specific command, such as copying agro operation data, use:

```sh
python src/main.py syngenta ag_operations data-copy --help
```

## JIRA Commands

### Component Classifier

Classify JIRA issues into components using LLM analysis.

**Usage**:
```bash
python src/main.py syngenta jira classify-components \
  --project-key CATALOG \
  --source-component "Legacy System" \
  --output output/classification.json \
  --dry-run
```

**Configuration**:
- Edit `src/domains/syngenta/jira/component_classifier_config.json` to define target components
- Set `PORTKEY_API_KEY` and `PORTKEY_PROVIDER_SLUG` in `.env`
- Configure `LLM_MODEL` (default: gpt-4o-mini)

**Output**: JSON file with classification results and summary statistics

## Debugging with VS Code

This project is set up to support debugging in Visual Studio Code. A local `launch.json` file in the `.vscode` directory (not versioned) holds the configurations for running the CLI with debugging capabilities.

### Debugging Setup

1. **Open Project in VS Code**: Make sure you have the project open in VS Code.

2. **Launch Configuration**:
   - Open the **Run and Debug** pane (`Ctrl+Shift+D`).
   - Select the configuration of the command you want to debug from the dropdown.
   - Hit the **Start Debugging** button or press `F5`.

### VS Code Debug Configuration (`launch.json`)

Here is a brief description of the debug configuration:

- **`program`**: Specifies the Python script to be executed (`src/main.py`).
- **`args`**: Arguments passed to the script, e.g., `syngenta jira cycle-time`.
- **`env`**: Environment variables such as `PYTHONPATH` to help locate the modules correctly.
- **`cwd`**: Sets the current working directory to the root of the project to ensure correct path resolution.

## Adding New Domain Commands

To add new commands to the CLI:

1. **Create a New Folder** in `src/domains/` for the new domain.
2. **Add Python Modules** inside the domain folder, each with a class that inherits from `BaseCommand` (`src/utils/command/base_command.py`) and implements `get_name()`, `get_arguments()` and `main()`.
3. **Use `args` Parameter**: Declare the command arguments in `get_arguments()`; `main()` receives them parsed.

For example, to create a new domain called `weather`, add `src/domains/weather` and create a file `get_weather.py` with a `BaseCommand` subclass that will be dynamically loaded by `src/main.py`.

## Troubleshooting

- **Import Errors**: If you encounter `No module named 'src'`, ensure `PYTHONPATH` includes the root directory (`src`). The `launch.json` configuration and environment variable help to mitigate these issues.
- **Command Not Listed**: The CLI skips classes that do not implement every abstract method of `BaseCommand`, and optional commands whose dependencies are not installed. Enable debug logging to see the reason.

## Contact and Support

For issues, please reach out to the project maintainer or raise an issue in the GitHub repository. Contributions are welcome!

## License

This project is licensed under the MIT License.
