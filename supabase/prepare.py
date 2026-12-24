"""Bundle the existing account template, labels and location options for Deno."""
import json
from pathlib import Path
import ast
root = Path(__file__).resolve().parents[1]
values = {s.targets[0].id: s.value for s in ast.parse((root/'quality.py').read_text()).body
          if isinstance(s,ast.Assign) and isinstance(s.targets[0],ast.Name)}
data = dict(hli=json.loads((root/'v2/app/talent/institutions.json').read_text())['hli'],types=ast.literal_eval(values['TYPES']),
            districts=['Kigali']+ast.literal_eval(values['DISTRICTS'].func.value).split(),
            profiles=(root/"templates/profiles.html").read_text(),
            admin=(root/"templates/admin.html").read_text(),
            html=(root/'templates/alerts.html').read_text())
(root/'supabase/functions/rwanda-accounts/view.ts').write_text('export default '+json.dumps(data)+';\n')
