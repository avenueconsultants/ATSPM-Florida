#region license
// Copyright 2026 Utah Departement of Transportation
// for DatabaseInstaller - DatabaseInstaller.Commands/ExportCflConfigCommand.cs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#endregion

using DatabaseInstaller.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.CommandLine;
using System.CommandLine.Hosting;
using System.CommandLine.NamingConventionBinder;

namespace DatabaseInstaller.Commands;

public sealed class ExportCflConfigCommand : Command, ICommandOption<ExportCflConfigCommandConfiguration>
{
    public const string DefaultOutput = "cfl-atspm-configuration.json";

    public ExportCflConfigCommand()
        : base("export-cfl-config", "Export existing ATSPM locations in the flattened CFL configuration format")
    {
        AddOption(OutputOption);
        AddOption(AgencyOption);
    }

    public Option<string> OutputOption { get; } = new(
        "--output",
        () => DefaultOutput,
        "Destination JSON file path");

    public Option<string?> AgencyOption { get; } = new(
        "--agency",
        "Only export locations whose jurisdiction matches this value");

    public ModelBinder<ExportCflConfigCommandConfiguration> GetOptionsBinder()
    {
        var binder = new ModelBinder<ExportCflConfigCommandConfiguration>();
        binder.BindMemberFromValue(configuration => configuration.Output, OutputOption);
        binder.BindMemberFromValue(configuration => configuration.Agency, AgencyOption);
        return binder;
    }

    public void BindCommandOptions(HostBuilderContext host, IServiceCollection services)
    {
        services.AddSingleton(GetOptionsBinder());
        services.AddOptions<ExportCflConfigCommandConfiguration>().BindCommandLine();
        services.AddSingleton<CflConfigurationExporter>();
        services.AddHostedService<ExportCflConfigHostedService>();
    }
}

public sealed class ExportCflConfigCommandConfiguration
{
    public string Output { get; set; } = ExportCflConfigCommand.DefaultOutput;
    public string? Agency { get; set; }
}
