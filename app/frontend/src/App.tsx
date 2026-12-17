import { useState } from "react";
import { Routes, Route, NavLink } from "react-router-dom";
import { TooltipProvider } from "@/components/ui/tooltip";
import { Button } from "@/components/ui/button";
import { Separator } from "@/components/ui/separator";
import { ScrollArea } from "@/components/ui/scroll-area";
import { cn } from "@/lib/utils";
import {
  LayoutDashboard,
  Search,
  GitMerge,
  Layers,
  BarChart3,
  DollarSign,
  Settings,
  PanelLeftClose,
  PanelLeft,
  Zap,
  Workflow as PipelinesIcon,
} from "lucide-react";

import Dashboard from "@/pages/Dashboard";
import Explorer from "@/pages/Explorer";
import Workflow from "@/pages/Workflow";
import Management from "@/pages/Management";
import Impact from "@/pages/Impact";
import CostPage from "@/pages/Cost";
import SettingsPage from "@/pages/Settings";
import PipelineRun from "@/pages/PipelineRun";
import Pipelines from "@/pages/Pipelines";

const NAV_ITEMS = [
  { to: "/", icon: LayoutDashboard, label: "Dashboard" },
  { to: "/pipelines", icon: PipelinesIcon, label: "Pipelines" },
  { to: "/explorer", icon: Search, label: "Pattern Explorer" },
  { to: "/workflow", icon: GitMerge, label: "MV Workflow" },
  { to: "/management", icon: Layers, label: "MV Management" },
  { to: "/impact", icon: BarChart3, label: "MV Impact" },
  { to: "/cost", icon: DollarSign, label: "Spend & Value" },
  { to: "/settings", icon: Settings, label: "Settings" },
];

function AppLayout({ children }: { children: React.ReactNode }) {
  const [collapsed, setCollapsed] = useState(false);

  return (
    <div className="flex h-screen overflow-hidden">
      {/* Sidebar */}
      <aside
        className={cn(
          "flex flex-col bg-sidebar text-sidebar-foreground border-r border-sidebar-border transition-all duration-200",
          collapsed ? "w-16" : "w-60"
        )}
      >
        {/* Logo area */}
        <div className="flex items-center gap-3 px-4 h-14 shrink-0">
          <div className="flex items-center justify-center w-8 h-8 rounded-lg bg-primary">
            <Zap className="h-4 w-4 text-primary-foreground" />
          </div>
          {!collapsed && (
            <div className="flex flex-col min-w-0">
              <span className="text-sm font-semibold truncate">Automated UC Metric Views</span>
              <span className="text-[10px] text-sidebar-foreground/60 truncate">Discovery and lifecycle</span>
            </div>
          )}
        </div>

        <Separator className="bg-sidebar-border" />

        {/* Navigation */}
        <ScrollArea className="flex-1 py-2">
          <nav className="flex flex-col gap-1 px-2">
            {NAV_ITEMS.map((item) => (
              <NavLink key={item.to} to={item.to} end={item.to === "/"}>
                {({ isActive }) => (
                  <Button
                    variant="ghost"
                    className={cn(
                      "w-full justify-start gap-3 text-sidebar-foreground/70 hover:text-sidebar-foreground hover:bg-sidebar-accent",
                      isActive && "bg-sidebar-accent text-sidebar-foreground font-medium",
                      collapsed && "justify-center px-0"
                    )}
                    size={collapsed ? "icon" : "default"}
                  >
                    <item.icon className="h-4 w-4 shrink-0" />
                    {!collapsed && <span className="truncate">{item.label}</span>}
                  </Button>
                )}
              </NavLink>
            ))}
          </nav>
        </ScrollArea>

        <Separator className="bg-sidebar-border" />

        {/* Collapse toggle */}
        <div className="p-2 shrink-0">
          <Button
            variant="ghost"
            size="icon"
            onClick={() => setCollapsed(!collapsed)}
            className="w-full text-sidebar-foreground/60 hover:text-sidebar-foreground hover:bg-sidebar-accent"
          >
            {collapsed ? <PanelLeft className="h-4 w-4" /> : <PanelLeftClose className="h-4 w-4" />}
          </Button>
        </div>
      </aside>

      {/* Main content - min-h-0 so nested flex/h-full layouts don’t collapse (white panel) */}
      <main className="flex min-h-0 flex-1 flex-col overflow-hidden bg-background">
        <div className="min-h-0 flex-1 overflow-auto">{children}</div>
      </main>
    </div>
  );
}

export default function App() {
  return (
    <TooltipProvider>
      <AppLayout>
        <Routes>
          <Route path="/" element={<Dashboard />} />
          <Route path="/explorer" element={<Explorer />} />
          <Route path="/workflow" element={<Workflow />} />
          <Route path="/management" element={<Management />} />
          <Route path="/impact" element={<Impact />} />
          <Route path="/cost" element={<CostPage />} />
          <Route path="/settings" element={<SettingsPage />} />
          <Route path="/pipelines" element={<Pipelines />} />
          <Route path="/pipeline/:runId" element={<PipelineRun />} />
        </Routes>
      </AppLayout>
    </TooltipProvider>
  );
}
