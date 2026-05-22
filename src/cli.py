"""DataPipelineAI CLI — Command-line interface for pipeline management."""
import argparse
import asyncio
import json
import logging
from .orchestrator import PipelineOrchestrator


def setup_logging(level: str = "INFO"):
    logging.basicConfig(level=getattr(logging, level.upper()),
                        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")


def parse_args():
    parser = argparse.ArgumentParser(description="DataPipelineAI — Multi-Agent Data Pipeline")
    sub = parser.add_subparsers(dest="command")

    run_p = sub.add_parser("run", help="Run a pipeline")
    run_p.add_argument("--sources", nargs="+", required=True, help="Source IDs to ingest from")
    run_p.add_argument("--targets", nargs="+", required=True, help="Target IDs to load to")
    run_p.add_argument("--pipeline-id", default="default", help="Pipeline identifier")

    sub.add_parser("status", help="Show system status")
    sub.add_parser("health", help="Run health check")

    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return parser.parse_args()


async def cmd_run(args):
    orch = PipelineOrchestrator()
    result = await orch.run_pipeline(args.sources, args.targets, args.pipeline_id)
    print(json.dumps(result, indent=2))


def cmd_status(_):
    orch = PipelineOrchestrator()
    print(json.dumps(orch.get_status(), indent=2))


def cmd_health(_):
    orch = PipelineOrchestrator()
    print(json.dumps(orch.get_health_check(), indent=2))


def main():
    args = parse_args()
    setup_logging(args.log_level)
    if args.command == "run":
        asyncio.run(cmd_run(args))
    elif args.command == "status":
        cmd_status(args)
    elif args.command == "health":
        cmd_health(args)
    else:
        parse_args()
