import { Light as SyntaxHighlighter } from "react-syntax-highlighter";
import { githubGist } from "react-syntax-highlighter/dist/esm/styles/hljs";

interface SqlPreviewProps {
  code: string;
  maxHeight?: string;
}

export default function SqlPreview({ code, maxHeight = "320px" }: SqlPreviewProps) {
  return (
    <div className="rounded-lg overflow-hidden border bg-muted/30" style={{ maxHeight }}>
      <SyntaxHighlighter
        language="sql"
        style={githubGist}
        customStyle={{
          margin: 0,
          padding: "1rem",
          fontSize: "0.8125rem",
          background: "transparent",
          overflow: "auto",
          maxHeight,
        }}
        wrapLongLines
      >
        {code || "-- No SQL available"}
      </SyntaxHighlighter>
    </div>
  );
}
