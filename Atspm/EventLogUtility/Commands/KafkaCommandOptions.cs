#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using System.CommandLine;
using System.CommandLine.Binding;

namespace Utah.Udot.Atspm.EventLogUtility.Commands;

internal static class KafkaCommandOptions
{
    internal static void SetIfExplicit<T>(BindingContext binding, Option<T> option, Action<T> setter)
    {
        var result = binding.ParseResult.FindResultFor(option);
        if (result is not null && !result.IsImplicit)
        {
            setter(binding.ParseResult.GetValueForOption(option)!);
        }
    }

    internal static bool IsKnownTimeZone(string value)
    {
        try
        {
            _ = TimeZoneInfo.FindSystemTimeZoneById(value);
            return true;
        }
        catch (TimeZoneNotFoundException) { return false; }
        catch (InvalidTimeZoneException) { return false; }
    }
}
