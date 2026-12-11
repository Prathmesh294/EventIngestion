using BenchmarkDotNet.Running;

BenchmarkSwitcher.FromAssembly(typeof(EventIngestion.Benchmarks.IngestionBenchmarks).Assembly).Run(args);
