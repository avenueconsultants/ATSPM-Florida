#region license
// Copyright 2026 Utah Departement of Transportation
// for DatabaseInstaller - DatabaseInstaller.Commands/ImportCflConfigCommand.cs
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

public sealed class ImportCflConfigCommand : Command, ICommandOption<ImportCflConfigCommandConfiguration>
{
    public const string DefaultUrl = "https://icmstat.cflsmartroads.com/api/atspm-configuration";

    public ImportCflConfigCommand()
        : base("import-cfl-config", "Import flattened CFL Smart Roads location configuration into ATSPM")
    {
        AddOption(UrlOption);
        AddOption(FileOption);
        AddOption(ModeOption);
        AddOption(EffectiveDateOption);
        AddOption(AgencyOption);
        AddOption(DryRunOption);
        AddOption(StrictOption);
    }

    public Option<string> UrlOption { get; } = new(
        "--url",
        () => DefaultUrl,
        "CFL Smart Roads ATSPM configuration endpoint");

    public Option<string?> FileOption { get; } = new(
        "--file",
        "Read CFL configuration from a local JSON file instead of --url");

    public Option<string> ModeOption { get; } = new(
        "--mode",
        () => "insert-only",
        "Import mode: insert-only, version, or update");

    public Option<DateTime?> EffectiveDateOption { get; } = new(
        "--effective-date",
        "Effective date/time for imported location versions; defaults to the current UTC time");

    public Option<string?> AgencyOption { get; } = new(
        "--agency",
        "Only import rows whose operating_agency matches this value");

    public Option<bool> DryRunOption { get; } = new(
        "--dry-run",
        "Download, validate, and report changes without writing to the database");

    public Option<bool> StrictOption { get; } = new(
        "--strict",
        "Abort the import when any feed validation error is found");

    public ModelBinder<ImportCflConfigCommandConfiguration> GetOptionsBinder()
    {
        var binder = new ModelBinder<ImportCflConfigCommandConfiguration>();
        binder.BindMemberFromValue(configuration => configuration.Url, UrlOption);
        binder.BindMemberFromValue(configuration => configuration.File, FileOption);
        binder.BindMemberFromValue(configuration => configuration.Mode, ModeOption);
        binder.BindMemberFromValue(configuration => configuration.EffectiveDate, EffectiveDateOption);
        binder.BindMemberFromValue(configuration => configuration.Agency, AgencyOption);
        binder.BindMemberFromValue(configuration => configuration.DryRun, DryRunOption);
        binder.BindMemberFromValue(configuration => configuration.Strict, StrictOption);
        return binder;
    }

    public void BindCommandOptions(HostBuilderContext host, IServiceCollection services)
    {
        services.AddSingleton(GetOptionsBinder());
        services.AddOptions<ImportCflConfigCommandConfiguration>().BindCommandLine();
        services.AddSingleton<CflConfigurationMapper>();
        services.AddHostedService<ImportCflConfigHostedService>();
    }
}

public sealed class ImportCflConfigCommandConfiguration
{
    public string Url { get; set; } = ImportCflConfigCommand.DefaultUrl;
    public string? File { get; set; }
    public string Mode { get; set; } = "insert-only";
    public DateTime? EffectiveDate { get; set; }
    public string? Agency { get; set; }
    public bool DryRun { get; set; }
    public bool Strict { get; set; }
}
