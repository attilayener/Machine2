# Contributing to Machine2

Thank you for considering contributing to Machine2! This project is an advanced AI agent framework with modular components for orchestration, planning, and execution.

## Code of Conduct

Please read and follow the [Code of Conduct](CODE_OF_CONDUCT.md) to ensure a welcoming environment for all contributors.

## Project Structure

Machine2 is organized into several key directories:

- `Aegis_Agents/` - Advanced analytics and real-time algorithm evolution tracking
- `BDI_FSM_AGENT/` - Belief-Desire-Intention finite state machine agent
- `MoeGUI/` - Graphical user interface components
- `py4qwhip/` - Python quarter project utilities
- `tests/` - E2E test runner and verification tests
- `data/` - Project data and configurations
- `logs/` - System logs and outputs

## Development Setup

1. **Fork the repository** and clone your fork locally
2. **Create a branch** from `main` with a descriptive name (e.g., `fix/issue-description`, `doc/improvement`)
3. **Install dependencies**: `pip install -r requirements.txt` (if applicable)
4. **Run the test suite**: `python -m pytest tests/` or follow the E2E test instructions

## Making Changes

### Code Contributions

- Follow the existing code style and conventions
- Write meaningful commit messages following the [Conventional Commits](https://www.conventionalcommits.org/) specification
- Include appropriate tests for new functionality
- Ensure all existing tests pass before submitting

### Documentation Contributions

- Update README.md with accurate setup and usage information
- Add or improve examples in the documentation
- Clarify ambiguous sections in existing docs
- Add missing documentation for new features

### Bug Reports

- Use the issue template provided
- Include steps to reproduce the bug
- Specify the environment (OS, Python version, etc.)
- Include relevant error messages and logs

### Feature Requests

- Describe the problem you're trying to solve
- Explain why this feature would be valuable
- Suggest possible implementation approaches

## Pull Request Process

1. **Ensure your changes are well-tested** - Run the full test suite
2. **Update documentation** - If your changes affect functionality, update relevant docs
3. **Fill out the PR template** - Use the provided template when creating a pull request
4. **Address feedback** - Respond to maintainer comments and make requested changes
5. **Wait for CI** - Ensure all CI checks pass before the PR is merged

## License

By contributing to Machine2, you agree that your contributions will be licensed under the project's license (see LICENSE file).

## Questions?

- Open an issue for general questions
- Contact the maintainers for direct communication